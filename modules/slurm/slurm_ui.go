// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"html/template"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

//go:embed templates/*
var templateFS embed.FS

const (
	defaultPageSize   = 50
	maxPageSize       = 200
	slurmNodesTableID = "slurm-nodes"

	drainReasonOthersLabel        = "Others"
	drainReasonSmallSliceMaxCount = 1
	maxOthersNodeIDsForUI         = 100
)

type slurmBulkActionConfig struct {
	TemporalUIBasePath string `json:"temporalUIBasePath"`
	TableID            string `json:"tableId"`
}

// SlurmStateFilterOptions contains all possible Slurm node states and flags for filter dropdowns.
// Taken from https://slurm.schedmd.com/scontrol.html#OPT_State_2
// This should be kept in sync with SLURM_STATE_MAP in maestro_slurm_scontrol_state_tag.ts
var SlurmStateFilterOptions = map[string]string{
	// States
	"ALLOCATED": "ALLOCATED",
	"DOWN":      "DOWN",
	"ERROR":     "ERROR",
	"FUTURE":    "FUTURE",
	"IDLE":      "IDLE",
	"MIXED":     "MIXED",
	"UNKNOWN":   "UNKNOWN",
	// Flags
	"CLOUD":            "CLOUD",
	"COMPLETING":       "COMPLETING",
	"DRAIN":            "DRAIN",
	"DYNAMIC":          "DYNAMIC",
	"INVALID_REG":      "INVALID_REG",
	"MAINTENANCE":      "MAINTENANCE",
	"NOT_RESPONDING":   "NOT_RESPONDING",
	"PERFCTRS":         "PERFCTRS",
	"PLANNED":          "PLANNED",
	"POWER_DOWN":       "POWER_DOWN",
	"POWERED_DOWN":     "POWERED_DOWN",
	"POWERING_DOWN":    "POWERING_DOWN",
	"POWERING_UP":      "POWERING_UP",
	"REBOOT_ISSUED":    "REBOOT_ISSUED",
	"REBOOT_REQUESTED": "REBOOT_REQUESTED",
	"RESERVED":         "RESERVED",
}

type slurmUI struct {
	activities *slurmActivities
}

type UIData struct {
	Title              string    `json:"title"`
	ActiveReservations []string  `json:"active_reservations"`
	Partitions         []string  `json:"partitions"`
	LastUpdated        time.Time `json:"last_updated"`
}

// SlurmDrainReasonData represents the aggregate data for the drain reasons view
type SlurmDrainReasonData struct {
	ClusterID         string    `json:"cluster_id"`
	Reason            string    `json:"reason"`
	ScontrolState     []string  `json:"scontrol_state"`
	NodeCount         int       `json:"node_count"`
	NodeList          string    `json:"node_list"` // Nodes in slurm syntax
	NodeIDs           []string  `json:"node_ids"`  // Individual node IDs for filtering
	AverageDrainTime  string    `json:"average_drain_time"`
	OldestDrainTime   time.Time `json:"oldest_drain_time"`
	NodeListTruncated bool      `json:"node_list_truncated"`
	TotalNodeIDs      int       `json:"total_node_ids"`
	avgDrainSeconds   float64
}

// RackUnhealthyDistribution represents a single bar in the distribution histogram
type RackUnhealthyDistribution struct {
	UnhealthyCount int `json:"unhealthyCount"` // Number of unhealthy nodes (0, 1, 2, ...)
	RackCount      int `json:"rackCount"`      // Number of racks with this unhealthy count
}

// ReservationDistribution represents a slice in the reservation pie chart
type ReservationDistribution struct {
	Reservation string `json:"reservation"` // Reservation name (or "No Reservation" for nodes without reservations)
	NodeCount   int    `json:"nodeCount"`   // Total nodes in this reservation across all racks
}

// rackKey is a composite key for identifying racks across clusters.
// Rack names are not unique across clusters, so we need both identifiers.
type rackKey struct {
	clusterID string
	rackName  string
}

var templateFuncs = template.FuncMap{
	"add": func(a, b int) int {
		return a + b
	},
	"sub": func(a, b int) int {
		return a - b
	},
	"mul": func(a, b int) int {
		return a * b
	},
	"min": func(a, b int) int {
		if a < b {
			return a
		}
		return b
	},
}

func newSlurmUI(activities *slurmActivities) *slurmUI {
	return &slurmUI{activities: activities}
}

func rackNamingConfigFromContext(ctx context.Context) RackNamingConfig {
	if tc := tenant.FromContext(ctx); tc != nil {
		if primary := tc.PrimaryTenant(); primary != nil && primary.ParsedConfig != nil {
			return RackNamingConfigFromParsedConfig(primary.ParsedConfig)
		}
	}
	return RackNamingConfig{}
}

func breakfixPoliciesFromContext(ctx context.Context) (BreakfixPoliciesConfig, error) {
	if tc := tenant.FromContext(ctx); tc != nil {
		if primary := tc.PrimaryTenant(); primary != nil {
			return breakfixPoliciesConfigFromParsedConfig(primary.ParsedConfig)
		}
	}
	return BreakfixPoliciesConfig{}, nil
}

// slurmNodeDBColumnMap maps table column IDs to database column names.
var slurmNodeDBColumnMap = map[string]string{
	"reason_changed_at": "n.reason_changed_at",
}

func (ui *slurmUI) registerAuthorizedRoutes(mux *authz.AuthorizedMux) {
	mux.HandleFunc("GET /slurm/nodes", rbac.ScopeSlurmView, ui.slurmOverviewEndpoint)

	// Register the racks endpoint (will show config error if not configured)
	mux.HandleFunc("GET /slurm/racks", rbac.ScopeSlurmView, ui.slurmRacksEndpoint)

	// API endpoints for lazy-loaded chart data
	mux.HandleFunc("GET /slurm/racks/distribution", rbac.ScopeSlurmView, ui.racksDistributionEndpoint)
	mux.HandleFunc("GET /slurm/racks/reservations", rbac.ScopeSlurmView, ui.racksReservationsEndpoint)

	mux.HandleFunc("PUT /slurm/racks/{cluster_id}/{rack_name}/metadata", rbac.ScopeSlurmRackAdmin, ui.handleUpdateRackMetadata)
}

func (ui *slurmUI) slurmRacksEndpoint(w http.ResponseWriter, r *http.Request) {
	if !rackNamingConfigFromContext(r.Context()).Validate() {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		htmlutil.RenderTemplate(r.Context(), templateFS, "templates/slurm_racks_overview.html", w, htmlutil.MapPage{
			"Title":        "Racks in Slurm",
			"ConfigError":  true,
			"ErrorMessage": "Rack naming pattern is not configured. Please configure all fields in [modules.slurm.rack_naming_pattern].",
		})
		return
	}

	racksTable, err := ui.createSlurmRacksTable(r.Context())
	if err != nil {
		slog.ErrorContext(r.Context(), "failed to create slurm racks table", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to create racks table")
		return
	}

	// Render the table within the overview page
	// Chart data is fetched lazily via separate API endpoints
	pageRenderer := func(tableHTML template.HTML, r *http.Request) ([]byte, error) {
		domainStateCounts, _ := ui.getDomainStateCounts(r.Context())
		return htmlutil.RenderTemplateBytes(r.Context(), templateFS, "templates/slurm_racks_overview.html", htmlutil.MapPage{
			"Table":             tableHTML,
			"Title":             "Racks in Slurm",
			"LastUpdated":       time.Now(),
			"DomainStateCounts": domainStateCounts,
		})
	}

	// Use the table's handler
	handler := racksTable.CreateHandler(pageRenderer)
	handler(w, r.WithContext(withDomainStateCounts(r.Context())))
}

// domainStateCountsKey is the context key used to pass per-state rack counts
// from slurmRacksTableProvider.GetData to the page renderer.
type domainStateCountsKey struct{}

func withDomainStateCounts(ctx context.Context) context.Context {
	return context.WithValue(ctx, domainStateCountsKey{}, &map[string]int{})
}

func publishDomainStateCounts(ctx context.Context, counts map[string]int) {
	if slot, ok := ctx.Value(domainStateCountsKey{}).(*map[string]int); ok && slot != nil {
		*slot = counts
	}
}

// getDomainStateCounts returns the per-state count map for the chip bar.
func (ui *slurmUI) getDomainStateCounts(ctx context.Context) (map[string]int, error) {
	if slot, ok := ctx.Value(domainStateCountsKey{}).(*map[string]int); ok && slot != nil && *slot != nil {
		return *slot, nil
	}
	return map[string]int{}, nil
}

// slurmRacksTableProvider implements htmlutil.DataProvider
type slurmRacksTableProvider struct {
	activities *slurmActivities
}

// GetData fetches and filters node data based on the provided request
func (p *slurmRacksTableProvider) GetData(ctx context.Context, req htmlutil.TableRequest) (htmlutil.TableData, error) {
	// Build cluster ID filter from request
	var clusterIDFilter string
	if clusterFilter, ok := req.Filters["cluster_id"]; ok && clusterFilter != "" {
		clusterIDFilter = clusterFilter
	}

	// Fetch all nodes (all clusters or filtered by cluster_id) using pagination
	const pageSize = 4096
	var allNodes []*Node

	for page := 1; ; page++ {
		result, err := p.activities.getNodesWithPagination(ctx, getNodesWithPaginationArgs{
			PaginationArgs: PaginationArgs{Page: page, PageSize: pageSize},
			NodeFilters:    NodeFilters{PartialClusterIDFilter: clusterIDFilter},
		})
		if err != nil {
			return htmlutil.TableData{}, fmt.Errorf("failed to get nodes: %w", err)
		}

		allNodes = append(allNodes, result.Nodes.Nodes...)

		// Break if we've fetched all nodes, or if no more results are returned
		if len(allNodes) >= result.Nodes.Total || len(result.Nodes.Nodes) == 0 {
			break
		}
	}

	rackCfg := rackNamingConfigFromContext(ctx)
	if !rackCfg.Validate() {
		return htmlutil.TableData{}, fmt.Errorf("rack naming configuration is invalid")
	}
	nodeIndexInRackRegex := regexp.MustCompile(rackCfg.NodeIDPattern)

	// Group nodes by cluster_id and rack name using regex.
	// Uses package-level rackKey type for composite key.
	rackMap := make(map[rackKey]map[int]*Node) // rackKey -> nodeIndex -> Node

	for _, node := range allNodes {
		// Extract rack name and node index from node ID using configured pattern
		matches := nodeIndexInRackRegex.FindStringSubmatch(node.NodeID)
		expectedGroups := 1 + max(rackCfg.RackNameMatchGroup, rackCfg.NodeIndexMatchGroup)
		if len(matches) < expectedGroups {
			continue // Skip nodes that don't match the expected naming pattern
		}

		rackName := matches[rackCfg.RackNameMatchGroup]
		nodeIndex, err := strconv.Atoi(matches[rackCfg.NodeIndexMatchGroup])
		if err != nil || nodeIndex < 1 || nodeIndex > rackCfg.NodesPerRack {
			continue // Skip invalid node indices
		}

		// Initialize rack map if needed
		key := rackKey{clusterID: node.ClusterID, rackName: rackName}
		if rackMap[key] == nil {
			rackMap[key] = make(map[int]*Node)
		}
		rackMap[key][nodeIndex] = node
	}

	// Convert rack map to sorted list
	rackKeys := make([]rackKey, 0, len(rackMap))
	for key := range rackMap {
		rackKeys = append(rackKeys, key)
	}
	// Sort by cluster_id first, then rack_name
	sort.Slice(rackKeys, func(i, j int) bool {
		if rackKeys[i].clusterID != rackKeys[j].clusterID {
			return rackKeys[i].clusterID < rackKeys[j].clusterID
		}
		return rackKeys[i].rackName < rackKeys[j].rackName
	})
	domainData, _ := p.loadDomainData(ctx, rackKeys)
	publishDomainStateCounts(ctx, computeDomainStateCounts(rackKeys, domainData))

	// Apply rack name filter if provided
	if rackFilter, ok := req.Filters["rack_name"]; ok && rackFilter != "" {
		nf, err := slurmutil.NewNodeListFilter(rackFilter)
		if err != nil {
			return htmlutil.TableData{}, err
		}
		filteredRacks := []rackKey{}
		for _, key := range rackKeys {
			if nf.Matches(key.rackName) {
				filteredRacks = append(filteredRacks, key)
			}
		}
		rackKeys = filteredRacks
	}

	// Pre-calculate healthy and unhealthy counts per rack for filtering and display
	rackUnhealthyCounts := make(map[rackKey]int)
	rackHealthyCounts := make(map[rackKey]int)
	for _, key := range rackKeys {
		nodesInRack := rackMap[key]
		unhealthyCount := 0
		healthyCount := 0
		for _, node := range nodesInRack {
			if node != nil && node.NodeID != "" {
				if isUnhealthyState(node.ScontrolState) {
					unhealthyCount++
				} else {
					healthyCount++
				}
			}
		}
		rackUnhealthyCounts[key] = unhealthyCount
		rackHealthyCounts[key] = healthyCount
	}

	// Apply unhealthy count filter if provided
	if unhealthyFilter, ok := req.Filters["unhealthy_count"]; ok && unhealthyFilter != "" {
		operator, value, err := parseFilterValue(unhealthyFilter)
		if err == nil {
			filteredRacks := []rackKey{}
			for _, key := range rackKeys {
				if matchesFilter(rackUnhealthyCounts[key], operator, value) {
					filteredRacks = append(filteredRacks, key)
				}
			}
			rackKeys = filteredRacks
		}
	}

	// Apply healthy count filter if provided
	if healthyFilter, ok := req.Filters["healthy_count"]; ok && healthyFilter != "" {
		operator, value, err := parseFilterValue(healthyFilter)
		if err == nil {
			filteredRacks := []rackKey{}
			for _, key := range rackKeys {
				if matchesFilter(rackHealthyCounts[key], operator, value) {
					filteredRacks = append(filteredRacks, key)
				}
			}
			rackKeys = filteredRacks
		}
	}

	// Apply reservation filter if provided
	if reservationFilter, ok := req.Filters["reservation"]; ok && reservationFilter != "" {
		filteredRacks := []rackKey{}
		for _, key := range rackKeys {
			nodesInRack := rackMap[key]
			hasReservation := false
			for _, node := range nodesInRack {
				if node != nil {
					// Check for "No Reservation" filter (nodes without reservations)
					if reservationFilter == "No Reservation" && len(node.ActiveReservations) == 0 {
						hasReservation = true
						break
					}
					// Check for specific reservation
					for _, res := range node.ActiveReservations {
						if res == reservationFilter {
							hasReservation = true
							break
						}
					}
					if hasReservation {
						break
					}
				}
			}
			if hasReservation {
				filteredRacks = append(filteredRacks, key)
			}
		}
		rackKeys = filteredRacks
	}

	if stateFilter, ok := req.Filters["domain_state"]; ok && stateFilter != "" {
		filteredRacks := []rackKey{}
		for _, key := range rackKeys {
			s := domainData[key].State
			if s == "" {
				s = "unknown"
			}
			if s == stateFilter {
				filteredRacks = append(filteredRacks, key)
			}
		}
		rackKeys = filteredRacks
	}

	if mf, ok := req.Filters["domain_metadata"]; ok && mf != "" {
		needle := strings.ToLower(mf)
		filteredRacks := []rackKey{}
		for _, key := range rackKeys {
			if strings.Contains(strings.ToLower(string(domainData[key].Metadata)), needle) {
				filteredRacks = append(filteredRacks, key)
			}
		}
		rackKeys = filteredRacks
	}

	// Paginate racks
	totalRacks := len(rackKeys)
	if totalRacks == 0 {
		return htmlutil.TableData{TotalItems: 0, Rows: []any{}}, nil
	}

	startIdx := (req.Page - 1) * req.PageSize
	endIdx := startIdx + req.PageSize
	if startIdx < 0 || startIdx >= totalRacks {
		startIdx = 0
		endIdx = req.PageSize
	}
	if endIdx > totalRacks {
		endIdx = totalRacks
	}

	paginatedRackKeys := rackKeys[startIdx:endIdx]

	// Build rows for paginated racks
	rows := make([]any, len(paginatedRackKeys))
	for i, key := range paginatedRackKeys {
		row := make(map[string]any)
		row["cluster_id"] = key.clusterID
		row["rack_name"] = key.rackName

		// Collect all nodes for the heatmap visualization
		// Also collect reservation data (nodes per reservation)
		nodesInRack := rackMap[key]
		allNodes := make([]Node, rackCfg.NodesPerRack)
		reservationNodes := make(map[string][]string) // reservation name -> list of node IDs
		var noReservationNodes []string
		for j := 1; j <= rackCfg.NodesPerRack; j++ {
			if node, ok := nodesInRack[j]; ok {
				allNodes[j-1] = *node
				// Track which nodes belong to each reservation
				if len(node.ActiveReservations) == 0 {
					noReservationNodes = append(noReservationNodes, node.NodeID)
				} else {
					for _, res := range node.ActiveReservations {
						reservationNodes[res] = append(reservationNodes[res], node.NodeID)
					}
				}
			} else {
				allNodes[j-1] = Node{}
				// Empty slots don't get added to the "no reservation" list
			}
		}
		// Use special key for no-reservation nodes (empty string won't conflict with real reservation names)
		reservationNodes[""] = noReservationNodes
		row["rack_nodes"] = allNodes
		row["rack_reservations"] = reservationNodes

		// Use pre-calculated counts
		row["unhealthy_count"] = rackUnhealthyCounts[key]
		row["healthy_count"] = rackHealthyCounts[key]

		info := domainData[key]
		state := info.State
		if state == "" {
			state = "unknown"
		}
		row["domain_state"] = state
		row["domain_metadata"] = domainMetadataCell{ClusterID: key.clusterID, RackName: key.rackName, Raw: info.Metadata}

		rows[i] = row
	}

	return htmlutil.TableData{
		TotalItems: totalRacks,
		Rows:       rows,
	}, nil
}

type domainInfo struct {
	State    string
	Metadata []byte
}

type domainMetadataCell struct {
	ClusterID string
	RackName  string
	Raw       []byte
}

func computeDomainStateCounts(rackKeys []rackKey, domainData map[rackKey]domainInfo) map[string]int {
	counts := map[string]int{
		"all":           0,
		"healthy":       0,
		"degraded":      0,
		"draining":      0,
		"with_provider": 0,
		"unknown":       0,
	}
	for _, k := range rackKeys {
		s := domainData[k].State
		if s == "" {
			s = "unknown"
		}
		counts[s]++
		counts["all"]++
	}
	return counts
}

func (p *slurmRacksTableProvider) loadDomainData(ctx context.Context, keys []rackKey) (map[rackKey]domainInfo, error) {
	if len(keys) == 0 || p.activities == nil || p.activities.pool == nil {
		return nil, nil
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	clusterSet := map[string]struct{}{}
	for _, k := range keys {
		clusterSet[k.clusterID] = struct{}{}
	}
	clusterIDs := make([]string, 0, len(clusterSet))
	for c := range clusterSet {
		clusterIDs = append(clusterIDs, c)
	}
	rows, err := p.activities.pool.Query(ctx,
		`SELECT cluster_id, name, COALESCE(state, ''), metadata
		 FROM domains
		 WHERE tenant_uuid = @tenant_uuid AND cluster_id = ANY(@cluster_ids)`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"cluster_ids": clusterIDs,
		})
	if err != nil {
		return nil, fmt.Errorf("failed to query domain data: %w", err)
	}
	defer rows.Close()
	out := map[rackKey]domainInfo{}
	for rows.Next() {
		var k rackKey
		var d domainInfo
		if err := rows.Scan(&k.clusterID, &k.rackName, &d.State, &d.Metadata); err != nil {
			return nil, fmt.Errorf("failed to scan domain row: %w", err)
		}
		out[k] = d
	}
	return out, rows.Err()
}

// validateReservationRegexFilter validates the reservations text filter, stripping an optional
// leading "!" used for exclusion so the remaining pattern is checked as a regex.
//
// Validation uses Go's RE2 engine (regexp.Compile) as an approximation of PostgreSQL's
// ~* ARE matcher. RE2 is generally a strict subset of ARE, so this rejects most invalid
// patterns early; it can falsely reject ARE-only features such as backreferences
// (e.g. (foo)\1). That tradeoff is intentional for reservation-name filters.
func validateReservationRegexFilter(filter string) error {
	if filter == "" {
		return nil
	}
	pattern := strings.TrimPrefix(filter, "!")
	if pattern == "" {
		return nil
	}
	if _, err := regexp.Compile(pattern); err != nil {
		return fmt.Errorf("invalid regex in reservations filter: %w", err)
	}
	return nil
}

// parseFilterValue parses a filter value like "=0", ">1", ">=2" into operator and value
func parseFilterValue(filterValue string) (string, int, error) {
	if len(filterValue) < 2 {
		return "", 0, fmt.Errorf("invalid filter value")
	}

	var operator string
	var valueStr string

	// Check for two-character operators first
	if len(filterValue) >= 3 && (filterValue[:2] == ">=" || filterValue[:2] == "<=" || filterValue[:2] == "!=") {
		operator = filterValue[:2]
		valueStr = filterValue[2:]
	} else if filterValue[0] == '=' || filterValue[0] == '>' || filterValue[0] == '<' {
		operator = string(filterValue[0])
		valueStr = filterValue[1:]
	} else {
		return "", 0, fmt.Errorf("invalid operator")
	}

	// Parse the numeric value
	value, err := strconv.Atoi(valueStr)
	if err != nil {
		return "", 0, fmt.Errorf("invalid numeric value: %w", err)
	}

	// Convert to SQL operators
	switch operator {
	case "=":
		operator = "eq"
	case "!=":
		operator = "ne"
	case ">":
		operator = "gt"
	case ">=":
		operator = "gte"
	case "<":
		operator = "lt"
	case "<=":
		operator = "lte"
	default:
		return "", 0, fmt.Errorf("unsupported operator: %s", operator)
	}

	return operator, value, nil
}

// matchesFilter checks if a count matches the given operator and value
func matchesFilter(count int, operator string, value int) bool {
	switch operator {
	case "eq":
		return count == value
	case "ne":
		return count != value
	case "gt":
		return count > value
	case "gte":
		return count >= value
	case "lt":
		return count < value
	case "lte":
		return count <= value
	default:
		return false
	}
}

func (ui *slurmUI) createSlurmRacksTable(ctx context.Context) (*htmlutil.Table, error) {
	canEditRackMetadata := rbac.Allowed(ctx, rbac.ScopeSlurmRackAdmin)
	// Create our data provider
	slurmRacksProvider := &slurmRacksTableProvider{activities: ui.activities}

	// Parse node popup template once for reuse
	nodePopupTmpl, tmplErr := template.New("node_popup").Funcs(template.FuncMap{
		"join":             strings.Join,
		"FormatSlurmState": FormatSlurmState,
		"renderTime":       htmlutil.RenderTime,
	}).ParseFS(templateFS, "templates/node_popup.html")
	if tmplErr != nil {
		return nil, fmt.Errorf("failed to parse node_popup template: %w", tmplErr)
	}

	fieldFormatters := map[string]htmlutil.FieldFormatter{
		"domain_metadata": func(value any) template.HTML {
			cell, _ := value.(domainMetadataCell)
			raw := cell.Raw
			if len(raw) == 0 {
				raw = []byte("{}")
			}
			var md map[string]any
			_ = json.Unmarshal(raw, &md)
			keys := make([]string, 0, len(md))
			for k := range md {
				keys = append(keys, k)
			}
			sort.Slice(keys, func(i, j int) bool {
				a, b := keys[i], keys[j]
				aR, bR := strings.HasPrefix(a, "state_"), strings.HasPrefix(b, "state_")
				if aR != bR {
					return aR
				}
				return a < b
			})
			var b strings.Builder
			b.WriteString(`<div class="flex items-center justify-between gap-2 py-1">`)
			b.WriteString(`<div class="flex flex-wrap gap-1 items-center">`)
			for _, k := range keys {
				val := fmt.Sprintf("%v", md[k])
				if t, err := time.Parse(time.RFC3339, val); err == nil {
					val = htmlutil.FormatDuration(time.Since(t))
				}
				fmt.Fprintf(&b, `<nve-badge color="gray-slate">%s: %s</nve-badge>`,
					template.HTMLEscapeString(k),
					template.HTMLEscapeString(val))
			}
			b.WriteString(`</div>`)
			if canEditRackMetadata {
				fmt.Fprintf(&b, `<nve-icon-button class="flex-shrink-0 opacity-0 group-hover:opacity-100 focus-visible:opacity-100 transition-opacity" container="flat" aria-label="Edit metadata" title="Edit metadata" data-edit-md data-cluster-id="%s" data-rack-name="%s" data-metadata="%s"><nve-icon name="edit" style="width: 1em; height: 1em"></nve-icon></nve-icon-button>`,
					template.HTMLEscapeString(cell.ClusterID),
					template.HTMLEscapeString(cell.RackName),
					template.HTMLEscapeString(string(raw)))
			}
			b.WriteString(`</div>`)
			return template.HTML(b.String())
		},
		"rack_reservations": func(value any) template.HTML {
			reservations, ok := value.(map[string][]string)
			if !ok || len(reservations) == 0 {
				return template.HTML(`<span class="text-xs" style="color: var(--nve-sys-text-muted-color)">—</span>`)
			}

			// Collect reservation names (skip empty string key = "No reservation", handled separately)
			names := make([]string, 0, len(reservations))
			for name := range reservations {
				if name != "" {
					names = append(names, name)
				}
			}
			// Sort by node count descending (most nodes first)
			sort.Slice(names, func(i, j int) bool {
				return len(reservations[names[i]]) > len(reservations[names[j]])
			})

			var html strings.Builder
			html.WriteString(`<div class="flex flex-wrap gap-1 py-1 items-start">`)

			// Show "No reservation" first if there are nodes without reservations
			if noResNodes, exists := reservations[""]; exists && len(noResNodes) > 0 {
				nodeList := slurmutil.ConvertToNodeListSyntax(noResNodes)
				fmt.Fprintf(&html, `<span role="button" tabindex="0" data-nodes="%s" data-tooltip-content="Copy: %s" interestfor="reservation-tooltip" onclick="maestro.copyToClipboard(this.dataset.nodes, { tooltipTrigger: this })" style="cursor: pointer"><nve-badge color="gray-slate">None (%d)</nve-badge></span>`,
					template.HTMLEscapeString(nodeList),
					template.HTMLEscapeString(nodeList),
					len(noResNodes))
			}

			// Then show all reservations
			for _, name := range names {
				nodes := reservations[name]
				nodeList := slurmutil.ConvertToNodeListSyntax(nodes)
				fmt.Fprintf(&html, `<span role="button" tabindex="0" data-nodes="%s" data-tooltip-content="Copy: %s" interestfor="reservation-tooltip" onclick="maestro.copyToClipboard(this.dataset.nodes, { tooltipTrigger: this })" style="cursor: pointer"><nve-badge color="purple-lavender">%s (%d)</nve-badge></span>`,
					template.HTMLEscapeString(nodeList),
					template.HTMLEscapeString(nodeList),
					template.HTMLEscapeString(name),
					len(nodes))
			}
			html.WriteString(`</div>`)
			return template.HTML(html.String())
		},
		"rack_nodes": func(value any) template.HTML {
			nodes, ok := value.([]Node)
			if !ok {
				return template.HTML(`<span class="text-xs text-gray-400">-</span>`)
			}

			var heatmapHTML strings.Builder
			heatmapHTML.WriteString(`<rack-heatmap>`)

			for _, node := range nodes {
				if node.NodeID == "" {
					// Empty placeholder node
					heatmapHTML.WriteString(`<rack-node state="" style="display:none"></rack-node>`)
				} else {
					primaryState := getMostImportantState(node.ScontrolState)

					// Render popup content using template
					var popupBuf strings.Builder
					if err := nodePopupTmpl.ExecuteTemplate(&popupBuf, "node_popup", node); err != nil {
						continue
					}
					popupContent := popupBuf.String()

					// ID used by shared tooltip (data-tooltip-content-id references this)
					// style="display:none" prevents FOUC before JS runs
					tooltipID := "rack-node-tt-" + template.HTMLEscapeString(node.NodeID)
					fmt.Fprintf(&heatmapHTML, `<rack-node id="%s" node-id="%s" state="%s" style="display:none">%s</rack-node>`,
						tooltipID,
						template.HTMLEscapeString(node.NodeID),
						template.HTMLEscapeString(primaryState),
						popupContent)
				}
			}

			heatmapHTML.WriteString(`</rack-heatmap>`)
			return template.HTML(heatmapHTML.String())
		},
	}

	columns := []htmlutil.Column{
		{
			ID:                                   "cluster_id",
			Header:                               "Cluster",
			Field:                                "cluster_id",
			Sortable:                             false,
			Filterable:                           true,
			MinWidth:                             "16ch",
			ShowCopyButtonWithFullContentTooltip: true,
		},
		{
			ID:                                   "rack_name",
			Header:                               "Rack",
			Field:                                "rack_name",
			Sortable:                             false,
			Filterable:                           true,
			FilterDescription:                    slurmutil.NodeListFilterDescription,
			MinWidth:                             "20ch",
			ShowCopyButtonWithFullContentTooltip: true,
		},
		{
			ID:       "rack_nodes",
			Header:   "Heatmap",
			Field:    "rack_nodes",
			Sortable: false,
			Width:    "360px",
		},
		{
			ID:                "healthy_count",
			Header:            "Healthy",
			Field:             "healthy_count",
			Sortable:          false,
			Filterable:        true,
			FilterDescription: "Operators: =, !=, >, >=, <, <= (e.g. >=2, !=0)",
			MinWidth:          "12ch",
		},
		{
			ID:                "unhealthy_count",
			Header:            "Unhealthy",
			Field:             "unhealthy_count",
			Sortable:          false,
			Filterable:        true,
			FilterDescription: "Operators: =, !=, >, >=, <, <= (e.g. >=2, !=0)",
			MinWidth:          "14ch",
		},
		{
			ID:         "domain_state",
			Header:     "State",
			Field:      "domain_state",
			MinWidth:   "16ch",
			Sortable:   false,
			Filterable: true,
			FilterType: "select",
			EnumOptions: map[string]string{
				"healthy":       "healthy",
				"degraded":      "degraded",
				"draining":      "draining",
				"with_provider": "with_provider",
				"unknown":       "unknown",
			},
			QuickFilter:        true,
			QuickFilterTooltip: "Filter by operator-asserted domain state",
			QuickFilterOptions: []htmlutil.QuickFilterOpt{
				{Label: "Degraded", FilterValue: "degraded"},
				{Label: "Draining", FilterValue: "draining"},
				{Label: "With provider", FilterValue: "with_provider"},
				{Label: "Unknown", FilterValue: "unknown"},
			},
		},
		{
			ID:                "domain_metadata",
			Header:            "Metadata",
			Field:             "domain_metadata",
			Sortable:          false,
			Filterable:        true,
			FilterDescription: "Substring match across all metadata keys/values (e.g. 'ABC-123', 'NVSwitch')",
		},
		{
			ID:          "reservation",
			Header:      "Reservation",
			Field:       "rack_reservations",
			Sortable:    false,
			Filterable:  true,
			Width:       "minmax(300px, 1fr)",
			WrapContent: true,
		},
	}

	// Create our table
	table, err := htmlutil.NewTable(
		htmlutil.TableOptions{
			ID:              "slurm-racks",
			BasePath:        "/slurm/racks",
			PageSizes:       []int{25, 50, 100, 250},
			FieldFormatters: fieldFormatters,
			Columns:         columns,
			DefaultSort: &htmlutil.SortOption{
				Column:    "rack_name",
				Direction: htmlutil.SortAsc,
			},
			ResizableColumns: true,
			RowClassFormatter: func(_ any, _ []any) string {
				return "group"
			},
		},
		slurmRacksProvider,
	)

	return table, err
}

// slurmNodeTableProvider implements htmlutil.DataProvider
type slurmNodeTableProvider struct {
	activities *slurmActivities
}

// GetData fetches and filters node data based on the provided request
func (p *slurmNodeTableProvider) GetData(ctx context.Context, req htmlutil.TableRequest) (htmlutil.TableData, error) {
	if err := req.ValidateRegexFilters("cluster_id", "state", "reason", "partitions"); err != nil {
		return htmlutil.TableData{}, err
	}
	if err := validateReservationRegexFilter(req.Filters["reservations_text"]); err != nil {
		return htmlutil.TableData{}, err
	}

	// Apply filters to the query
	args := getNodesWithPaginationArgs{
		PaginationArgs: PaginationArgs{
			Page:     req.Page,
			PageSize: req.PageSize,
		},
	}

	// Apply filters from the request to our args
	if clusterFilter, ok := req.Filters["cluster_id"]; ok && clusterFilter != "" {
		args.PartialClusterIDFilter = clusterFilter
	}
	if nodeFilter, ok := req.Filters["node_id"]; ok && nodeFilter != "" {
		// Handle exclusion filter (e.g., "!cpu" means exclude nodes starting with "cpu")
		if strings.HasPrefix(nodeFilter, "!") {
			args.ExcludeNodeIDPrefix = strings.TrimPrefix(nodeFilter, "!")
		} else {
			var err error
			args.NodeIDFilter, err = slurmutil.NewNodeListFilter(nodeFilter)
			if err != nil {
				return htmlutil.TableData{}, err
			}
		}
	}
	if stateFilter, ok := req.Filters["state"]; ok && stateFilter != "" {
		var states []string
		for _, v := range strings.Split(stateFilter, ",") {
			if v = strings.TrimSpace(v); v != "" {
				states = append(states, v)
			}
		}
		if len(states) == 1 {
			args.PartialStateFilter = states[0]
		} else if len(states) > 1 {
			args.ExactStatesFilter = states
		}
	}
	if reasonFilter, ok := req.Filters["reason"]; ok && reasonFilter != "" {
		args.PartialReasonFilter = reasonFilter
	}
	if partitionFilter, ok := req.Filters["partitions"]; ok && partitionFilter != "" {
		args.PartialPartitionFilter = partitionFilter
	}

	if reservationFilter, ok := req.Filters["reservations"]; ok && reservationFilter != "" {
		operator, value, err := parseFilterValue(reservationFilter)
		if err == nil {
			args.ReservationCountOperator = operator
			args.ReservationCountValue = value
		} else {
			args.PartialReservationFilter = reservationFilter
		}
	}

	if textFilter, ok := req.Filters["reservations_text"]; ok && textFilter != "" {
		args.PartialReservationFilter = textFilter
	}

	if textFilter, ok := req.Filters["node_id_text"]; ok && textFilter != "" {
		var err error
		args.NodeIDFilter, err = slurmutil.NewNodeListFilter(textFilter)
		if err != nil {
			return htmlutil.TableData{}, err
		}
	}

	if req.SortColumn != "" {
		if dbColumn, ok := slurmNodeDBColumnMap[req.SortColumn]; ok {
			args.SortOrder = "ASC"
			if req.SortDir == htmlutil.SortDesc {
				args.SortOrder = "DESC"
			}
			args.SortBy = dbColumn
		}
	}

	// Get nodes with pagination from the activities
	result, err := p.activities.getNodesWithPagination(ctx, args)
	if err != nil {
		return htmlutil.TableData{}, fmt.Errorf("failed to get nodes: %w", err)
	}

	// Format the data for the table
	rows := make([]any, len(result.Nodes.Nodes))
	for i, node := range result.Nodes.Nodes {
		reservationsString := strings.Join(node.ActiveReservations, ", ")
		partitionsString := strings.Join(node.Partitions, ", ")

		status := "Current"
		if node.Stale {
			status = "Stale"
		}

		// The TableData expects rows to be a []any where each item is a map[string]any
		rowData := map[string]any{
			"cluster_id":        node.ClusterID,
			"node_id":           node.NodeID,
			"state":             node.ScontrolState,
			"reservations":      reservationsString,
			"partitions":        partitionsString,
			"reason":            node.Reason,
			"reason_changed_at": node.ReasonChangedAt,
			"status":            status,
			"stale":             node.Stale,
		}
		rows[i] = rowData
	}

	return htmlutil.TableData{
		TotalItems: result.Nodes.Total,
		Rows:       rows,
	}, nil
}

func slurmNodeBulkActionOnClick(operation string, temporalUIBasePath string) template.JS {
	configJSON, _ := json.Marshal(slurmBulkActionConfig{
		TemporalUIBasePath: temporalUIBasePath,
		TableID:            slurmNodesTableID,
	})
	return template.JS(fmt.Sprintf(`maestro.resolveSlurmNodeBulkOperation(%q, selectedRows, %s)`, operation, configJSON))
}

// createSlurmNodeTable creates and configures the slurm node table
func (ui *slurmUI) createSlurmNodeTable(ctx context.Context, temporalUIBasePath string) (*htmlutil.Table, error) {
	canOperate := rbac.Allowed(ctx, rbac.ScopeWorkflowOperate)
	// Create our data provider
	slurmNodeProvider := &slurmNodeTableProvider{activities: ui.activities}

	// Create field formatters for custom rendering
	fieldFormatters := map[string]htmlutil.FieldFormatter{
		"state": func(value any) template.HTML {
			// Try to access the row data with the special __row accessor
			stateArray, ok := value.([]string)
			if !ok {
				return template.HTML(fmt.Sprintf("%v %T", value, value))
			}

			return FormatSlurmState(stateArray)
		},
		"reservations": func(value any) template.HTML {
			val, ok := value.(string)
			if !ok || val == "" {
				return ""
			}
			reservations := strings.Split(val, ", ")
			return htmlutil.FormatSlurmReservations(reservations)
		},
		"reason": formatSlurmNodeReason,
		"reason_changed_at": func(value any) template.HTML {
			val, ok := value.(time.Time)
			if !ok || val.IsZero() {
				return ""
			}
			return template.HTML(fmt.Sprintf(`<time-renderer timestamp="%s"></time-renderer>`, val.Format(time.RFC3339Nano)))
		},
		"partitions": func(value any) template.HTML {
			val, ok := value.(string)
			if !ok || val == "" {
				return ""
			}
			partitions := strings.Split(val, ", ")
			return htmlutil.FormatSlurmPartitions(partitions)
		},
	}

	// Create our table
	tableOpts := htmlutil.TableOptions{
		ID:              slurmNodesTableID,
		BasePath:        "/slurm/nodes",
		PageSizes:       []int{25, 50, 100, 250},
		FieldFormatters: fieldFormatters,
		Columns: []htmlutil.Column{
			{
				ID:                "cluster_id",
				Header:            "Cluster ID",
				Field:             "cluster_id",
				Width:             "200px",
				Sortable:          false,
				Filterable:        true,
				FilterDescription: htmlutil.RegexFilterDescription,
			},
			{
				ID:                 "node_id",
				Header:             "Node ID",
				Field:              "node_id",
				Width:              "160px",
				Sortable:           false,
				Filterable:         true,
				FilterType:         "select",
				FilterDescription:  slurmutil.NodeListFilterDescription,
				QuickFilter:        true,
				QuickFilterTooltip: "Filter by node type",
				QuickFilterOptions: []htmlutil.QuickFilterOpt{
					{Label: "Not CPU", FilterValue: "!cpu"},
				},
				Href: func(row any) string {
					if m, ok := row.(map[string]any); ok {
						if nodeID, ok := m["node_id"].(string); ok && nodeID != "" {
							return "/monitor/node?nodeId=" + template.URLQueryEscaper(nodeID)
						}
					}
					return ""
				},
			},
			{
				ID:                "state",
				Header:            "State",
				Field:             "state",
				Width:             "280px",
				Sortable:          false,
				Filterable:        true,
				FilterType:        "select",
				MultiSelectFilter: true,
				EnumOptions:       SlurmStateFilterOptions,
				WrapContent:       true,
			},
			{
				ID:                 "reservations",
				Header:             "Reservations",
				Field:              "reservations",
				Sortable:           false,
				Filterable:         true,
				FilterType:         "select",
				FilterDescription:  "case-insensitive regex. Include: ^oos, maint|sla. Exclude: !maint, !^(oos|sla).",
				Width:              "260px",
				WrapContent:        true,
				QuickFilter:        true,
				QuickFilterTooltip: "Filter by reservation count",
				QuickFilterOptions: []htmlutil.QuickFilterOpt{
					{Label: "Zero", FilterValue: "=0"},
					{Label: "One", FilterValue: "=1"},
					{Label: "Multiple", FilterValue: ">1"},
				},
			},
			{
				ID:                "partitions",
				Header:            "Partitions",
				Field:             "partitions",
				Width:             "300px",
				Sortable:          false,
				Filterable:        true,
				FilterDescription: htmlutil.RegexFilterDescription,
				WrapContent:       true,
			},
			{
				ID:                                   "reason",
				Header:                               "Reason",
				Field:                                "reason",
				Sortable:                             false,
				Filterable:                           true,
				FilterDescription:                    htmlutil.RegexFilterDescription,
				ShowCopyButtonWithFullContentTooltip: true,
			},
			{
				ID:       "reason_changed_at",
				Header:   "Reason Changed At",
				Field:    "reason_changed_at",
				Width:    "180px",
				Sortable: true,
			},
		},
		DefaultSort: &htmlutil.SortOption{
			Column:    "node_id",
			Direction: htmlutil.SortAsc,
		},
		ExportFormats: []htmlutil.ExportFormat{
			{
				Format: "CSV",
				Options: []htmlutil.ExportOption{
					{Label: "Filtered", URL: "#"},
					{Label: "Full", URL: "/slurm/nodes?format=csv"},
				},
			},
		},
	}
	if canOperate {
		tableOpts.MultiSelect = &htmlutil.MultiSelectConfig{
			Enabled:        true,
			IDField:        "node_id",
			SecondaryField: "cluster_id",
			BulkActions: []htmlutil.BulkAction{
				{ID: "cancel", Label: "Cancel Workflow", OnClick: slurmNodeBulkActionOnClick("cancel", temporalUIBasePath)},
				{ID: "restart", Label: "Restart Workflow", OnClick: slurmNodeBulkActionOnClick("restart", temporalUIBasePath)},
			},
		}
	}
	table, err := htmlutil.NewTable(tableOpts, slurmNodeProvider)

	return table, err
}

func (ui *slurmUI) slurmOverviewEndpoint(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	temporalUIBasePath := htmlutil.AuthorizedTemporalUIBaseURL(ctx)

	// Create slurm node table
	nodesTable, err := ui.createSlurmNodeTable(ctx, temporalUIBasePath)
	if err != nil {
		slog.ErrorContext(r.Context(), "failed to create slurm node table", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to create node table")
		return
	}

	// Run database queries concurrently for faster page loads
	var (
		result           *getNodesWithPaginationResult
		nodesErr         error
		drainReasonData  []SlurmDrainReasonData
		drainReasonError string
		wg               sync.WaitGroup
	)

	wg.Add(2)

	// Query 1: Get unique active reservations and partitions from all nodes
	go func() {
		defer wg.Done()
		result, nodesErr = ui.activities.getNodesWithPagination(ctx, getNodesWithPaginationArgs{
			PaginationArgs: PaginationArgs{
				Page:     1,
				PageSize: maxPageSize, // Use max to get all nodes for summary data
			},
		})
	}()

	// Query 2: Get drain reason data for the pie chart (non-fatal if this fails)
	go func() {
		defer wg.Done()
		var err error
		drainReasonData, err = ui.getDrainReasonData(ctx)
		if err != nil {
			drainReasonError = fmt.Sprintf("Could not fetch drain reason data: %v", err)
			drainReasonData = nil
			return
		}
		drainReasonData = aggregateSmallDrainReasonSlices(drainReasonData, drainReasonSmallSliceMaxCount)
	}()

	wg.Wait()

	// Check for fatal error from nodes query
	if nodesErr != nil {
		slog.ErrorContext(r.Context(), "failed to get slurm nodes", "error", nodesErr)
		htmlutil.WriteInternalServerError(w, r, "Failed to get nodes")
		return
	}

	// Calculate totals for drain reasons
	totalDrainedNodes := 0
	totalReasons := len(drainReasonData)
	for _, data := range drainReasonData {
		totalDrainedNodes += data.NodeCount
	}

	// Create JSON version of drain reason data with formatted time for JavaScript
	var drainReasonDataJSON template.JS
	if len(drainReasonData) > 0 {
		type drainReasonJSData struct {
			Reason             string   `json:"reason"`
			ClusterID          string   `json:"clusterID"`
			NodeCount          int      `json:"nodeCount"`
			NodeList           string   `json:"nodeList"`
			DisplayedNodeCount int      `json:"displayedNodeCount"`
			TotalNodeIDs       int      `json:"totalNodeIDs"`
			NodeListTruncated  bool     `json:"nodeListTruncated"`
			AverageDrainTime   string   `json:"averageDrainTime"`
			OldestDrainTime    string   `json:"oldestDrainTime"`
			ScontrolState      []string `json:"scontrolState"`
		}
		jsData := make([]drainReasonJSData, len(drainReasonData))
		for i, d := range drainReasonData {
			reason := d.Reason
			if reason == "" {
				reason = "No reason specified"
			}
			jsData[i] = drainReasonJSData{
				Reason:             reason,
				ClusterID:          d.ClusterID,
				NodeCount:          d.NodeCount,
				NodeList:           d.NodeList,
				DisplayedNodeCount: len(d.NodeIDs),
				TotalNodeIDs:       d.TotalNodeIDs,
				NodeListTruncated:  d.NodeListTruncated,
				AverageDrainTime:   d.AverageDrainTime,
				OldestDrainTime:    d.OldestDrainTime.Format(time.RFC3339),
				ScontrolState:      d.ScontrolState,
			}
		}
		jsonBytes, _ := json.Marshal(jsData)
		drainReasonDataJSON = template.JS(jsonBytes)
	}

	// Extract unique reservations and partitions
	activeReservations := make(map[string]bool)
	partitions := make(map[string]bool)

	for _, node := range result.Nodes.Nodes {
		for _, res := range node.ActiveReservations {
			activeReservations[res] = true
		}
		for _, part := range node.Partitions {
			partitions[part] = true
		}
	}

	// Convert maps to slices
	activeReservationsList := make([]string, 0, len(activeReservations))
	for res := range activeReservations {
		activeReservationsList = append(activeReservationsList, res)
	}
	sort.Strings(activeReservationsList)

	partitionsList := make([]string, 0, len(partitions))
	for part := range partitions {
		partitionsList = append(partitionsList, part)
	}
	sort.Strings(partitionsList)

	// Render the table within the overview page
	pageRenderer := func(tableHTML template.HTML, r *http.Request) ([]byte, error) {
		breakfixPolicies, err := breakfixPoliciesFromContext(r.Context())
		if err != nil {
			return nil, err
		}
		return htmlutil.RenderTemplateBytes(r.Context(), templateFS, "templates/slurm_overview.html", htmlutil.MapPage{
			"Table":               tableHTML,
			"Title":               "Slurm Overview",
			"ActiveReservations":  activeReservationsList,
			"Partitions":          partitionsList,
			"LastUpdated":         time.Now(),
			"TotalNodes":          result.Nodes.Total,
			"DrainReasonDataJSON": drainReasonDataJSON,
			"TotalDrainedNodes":   totalDrainedNodes,
			"TotalReasons":        totalReasons,
			"DrainReasonError":    drainReasonError,
			"BreakfixPolicies":    breakfixPolicies,
		})
	}

	// Use the table's handler
	handler := nodesTable.CreateHandler(pageRenderer)
	handler(w, r)
}

// getDrainReasonData fetches aggregated drain reason data
func (ui *slurmUI) getDrainReasonData(ctx context.Context) ([]SlurmDrainReasonData, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	query := `
		WITH drain_aggregates AS (
			SELECT 
				n.cluster_id,
				n.reason,
				n.scontrol_state,
				COUNT(*) as node_count,
				array_agg(n.node_id ORDER BY n.node_id) as node_ids,
				AVG(EXTRACT(EPOCH FROM (now() - n.reason_changed_at))) as avg_drain_seconds,
				MIN(n.reason_changed_at) as oldest_drain_time
			FROM slurm_nodes n
			WHERE n.tenant_uuid = @tenant_uuid
			AND n.stale = false
			AND n.reason != ''
			AND (n.scontrol_state && ARRAY['DOWN'::text, 'DRAIN'::text])
			AND NOT n.scontrol_state && ARRAY['ALLOCATED'::text, 'MIXED'::text, 'UNKNOWN'::text, 'FUTURE'::text]
			GROUP BY n.cluster_id, n.reason, n.scontrol_state
		)
		SELECT 
			cluster_id,
			reason,
			scontrol_state,
			node_count,
			node_ids,
			avg_drain_seconds,
			oldest_drain_time AT TIME ZONE 'UTC' as oldest_drain_time
		FROM drain_aggregates
		ORDER BY cluster_id, node_count DESC, reason;
	`

	rows, err := ui.activities.pool.Query(ctx, query, pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to query drain reason data: %w", err)
	}
	defer rows.Close()

	var drainReasonData []SlurmDrainReasonData
	for rows.Next() {
		var (
			clusterID       string
			reason          string
			scontrolState   []string
			nodeCount       int
			nodeIDs         []string
			avgDrainSeconds float64
			oldestDrainTime time.Time
		)

		err := rows.Scan(
			&clusterID,
			&reason,
			&scontrolState,
			&nodeCount,
			&nodeIDs,
			&avgDrainSeconds,
			&oldestDrainTime,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		// Convert node IDs to slurm syntax
		nodeList := slurmutil.ConvertToNodeListSyntax(nodeIDs)

		// Format average drain time as human-readable duration
		avgDuration := time.Duration(avgDrainSeconds) * time.Second
		avgDrainTime := htmlutil.FormatDuration(avgDuration)

		drainReasonData = append(drainReasonData, SlurmDrainReasonData{
			ClusterID:        clusterID,
			Reason:           reason,
			ScontrolState:    scontrolState,
			NodeCount:        nodeCount,
			NodeList:         nodeList,
			NodeIDs:          nodeIDs,
			AverageDrainTime: avgDrainTime,
			OldestDrainTime:  oldestDrainTime,
			TotalNodeIDs:     len(nodeIDs),
			avgDrainSeconds:  avgDrainSeconds,
		})
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}

	return drainReasonData, nil
}

func aggregateSmallDrainReasonSlices(data []SlurmDrainReasonData, maxNodeCount int) []SlurmDrainReasonData {
	if len(data) == 0 || maxNodeCount < 1 {
		return data
	}

	// Final combined slice to return
	combined := make([]SlurmDrainReasonData, 0, len(data))

	// Small slices to aggregate
	var smallSlices []SlurmDrainReasonData

	for _, item := range data {
		if item.NodeCount <= maxNodeCount {
			smallSlices = append(smallSlices, item)
		} else {
			combined = append(combined, item)
		}
	}

	if len(smallSlices) == 0 {
		return data
	}

	stateSet := map[string]struct{}{}
	allNodeIDs := make([]string, 0)
	totalNodes := 0
	weightedAvgDrainSeconds := 0.0
	oldestDrainTime := smallSlices[0].OldestDrainTime

	// Aggregate the small slices
	for _, item := range smallSlices {
		totalNodes += item.NodeCount
		allNodeIDs = append(allNodeIDs, item.NodeIDs...)
		weightedAvgDrainSeconds += item.avgDrainSeconds * float64(item.NodeCount)
		if item.OldestDrainTime.Before(oldestDrainTime) {
			oldestDrainTime = item.OldestDrainTime
		}
		for _, state := range item.ScontrolState {
			stateSet[state] = struct{}{}
		}
	}

	sort.Strings(allNodeIDs)

	// Remove duplicate node IDs
	allNodeIDs = slices.Compact(allNodeIDs)
	totalNodeIDs := len(allNodeIDs)
	nodeListTruncated := totalNodeIDs > maxOthersNodeIDsForUI
	othersNodeIDs := allNodeIDs
	if nodeListTruncated {
		othersNodeIDs = othersNodeIDs[:maxOthersNodeIDsForUI]
	}

	aggregatedStates := make([]string, 0, len(stateSet))
	for state := range stateSet {
		aggregatedStates = append(aggregatedStates, state)
	}
	sort.Strings(aggregatedStates)

	aggregatedAvgDrainSeconds := weightedAvgDrainSeconds / float64(totalNodes)

	// Create the aggregated slice for small slices
	aggregated := SlurmDrainReasonData{
		Reason:            drainReasonOthersLabel,
		ScontrolState:     aggregatedStates,
		NodeCount:         totalNodes,
		NodeList:          slurmutil.ConvertToNodeListSyntax(othersNodeIDs),
		NodeIDs:           othersNodeIDs,
		AverageDrainTime:  htmlutil.FormatDuration(time.Duration(aggregatedAvgDrainSeconds) * time.Second),
		OldestDrainTime:   oldestDrainTime,
		NodeListTruncated: nodeListTruncated,
		TotalNodeIDs:      totalNodeIDs,
	}

	return append(combined, aggregated)
}

// isUnhealthyState checks if any of the node's states indicate an unhealthy condition.
// Unhealthy states: DOWN, DRAIN, NOT_RESPONDING, FUTURE
func isUnhealthyState(states []string) bool {
	unhealthyStates := map[string]bool{
		"DOWN":           true,
		"DRAIN":          true,
		"NOT_RESPONDING": true,
		"FUTURE":         true,
	}
	for _, state := range states {
		if unhealthyStates[strings.ToUpper(state)] {
			return true
		}
	}
	return false
}

// getRackUnhealthyDistribution calculates the distribution of racks by unhealthy node count.
// Uses SQL-level aggregation for efficiency instead of fetching all nodes.
func (ui *slurmUI) getRackUnhealthyDistribution(ctx context.Context) ([]RackUnhealthyDistribution, error) {
	rackCfg := rackNamingConfigFromContext(ctx)
	if !rackCfg.Validate() {
		return []RackUnhealthyDistribution{}, nil
	}

	result, err := ui.activities.getRackUnhealthyDistribution(ctx, getRackUnhealthyDistributionArgs{
		RackPattern:        rackCfg.NodeIDPattern,
		RackNameMatchGroup: rackCfg.RackNameMatchGroup,
	})
	if err != nil {
		return nil, err
	}

	distribution := make([]RackUnhealthyDistribution, 0, len(result.Distribution))
	for _, row := range result.Distribution {
		distribution = append(distribution, RackUnhealthyDistribution(row))
	}

	return distribution, nil
}

// getReservationDistribution calculates the distribution of nodes across reservations.
// Uses SQL-level aggregation for efficiency instead of fetching all nodes.
func (ui *slurmUI) getReservationDistribution(ctx context.Context) ([]ReservationDistribution, error) {
	result, err := ui.activities.getReservationDistribution(ctx, getReservationDistributionArgs{})
	if err != nil {
		return nil, err
	}

	distribution := make([]ReservationDistribution, 0, len(result.Distribution))
	for _, row := range result.Distribution {
		distribution = append(distribution, ReservationDistribution(row))
	}

	return distribution, nil
}

// racksDistributionEndpoint returns JSON data for the rack unhealthy distribution chart
func (ui *slurmUI) racksDistributionEndpoint(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	data, err := ui.getRackUnhealthyDistribution(ctx)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to get distribution data: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(data); err != nil {
		http.Error(w, fmt.Sprintf("failed to encode response: %v", err), http.StatusInternalServerError)
		return
	}
}

func (ui *slurmUI) handleUpdateRackMetadata(w http.ResponseWriter, r *http.Request) {
	var md map[string]any
	if err := json.NewDecoder(r.Body).Decode(&md); err != nil {
		http.Error(w, fmt.Sprintf("invalid JSON body: %v", err), http.StatusBadRequest)
		return
	}
	raw, err := json.Marshal(md)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to marshal metadata: %v", err), http.StatusInternalServerError)
		return
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(r.Context(), tenant.DefaultTenantUUID)
	if _, err := ui.activities.pool.Exec(r.Context(),
		`INSERT INTO domains (tenant_uuid, cluster_id, name, metadata, updated_at)
		 VALUES (@tenant_uuid, @cluster_id, @name, @metadata::jsonb, now())
		 ON CONFLICT (tenant_uuid, cluster_id, name) DO UPDATE
		 SET metadata = @metadata::jsonb, updated_at = now()`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"cluster_id":  r.PathValue("cluster_id"),
			"name":        r.PathValue("rack_name"),
			"metadata":    raw,
		}); err != nil {
		http.Error(w, fmt.Sprintf("failed to update metadata: %v", err), http.StatusInternalServerError)
		return
	}
}

// racksReservationsEndpoint returns JSON data for the reservation distribution chart
func (ui *slurmUI) racksReservationsEndpoint(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	data, err := ui.getReservationDistribution(ctx)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to get reservation data: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(data); err != nil {
		http.Error(w, fmt.Sprintf("failed to encode response: %v", err), http.StatusInternalServerError)
		return
	}
}

// getMostImportantState returns the most concerning state for an operator to address.
func getMostImportantState(states []string) string {
	if len(states) == 0 {
		return ""
	}

	upperStates := make([]string, len(states))
	for i, state := range states {
		upperStates[i] = strings.ToUpper(state)
	}

	priorityOrder := []string{
		"MAINTENANCE",
		"DOWN",
		"DRAIN",
		"ERROR",
		"UNKNOWN",
		"MIXED",
		"ALLOCATED",
		"PLANNED",
		"IDLE",
		"FUTURE",
	}
	// Iterate through the priority order and return the first state that is present in the states slice
	for _, state := range priorityOrder {
		if slices.Contains(upperStates, state) {
			return state
		}
	}

	// This should never happen, but just in case
	return ""
}

// getNodeStateColors returns the appropratiate	color for a node state
// getNodeStateColor returns an Elements color name for the given Slurm state.
// These color names correspond to --nve-ref-color-{name}-{shade} CSS variables.
func getNodeStateColor(state string) string {
	stateUpper := strings.ToUpper(state)
	switch stateUpper {
	case "MAINTENANCE":
		return "yellow-nova"
	case "DOWN", "ERROR":
		return "red-cardinal"
	case "DRAIN":
		return "red-tomato"
	case "UNKNOWN":
		return "orange-pumpkin"
	case "MIXED":
		return "purple-lavender"
	case "ALLOCATED", "PLANNED":
		return "green-grass"
	case "IDLE":
		return "blue-cobalt"
	case "FUTURE":
		fallthrough
	default:
		return "gray-slate"
	}
}

func FormatSlurmState(states []string) template.HTML {
	var tags []string
	for _, state := range states {
		tags = append(tags, fmt.Sprintf(`<maestro-slurm-scontrol-state-tag state="%s"></maestro-slurm-scontrol-state-tag>`, template.HTMLEscapeString(state)))
	}
	return template.HTML(strings.Join(tags, " "))
}

func FormatArray(items []string) template.HTML {
	return htmlutil.FormatArray(items)
}

func formatSlurmNodeReason(value any) template.HTML {
	val, ok := value.(string)
	if !ok {
		return ""
	}
	return template.HTML(template.HTMLEscapeString(val))
}
