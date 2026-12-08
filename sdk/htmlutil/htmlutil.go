// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package htmlutil

import (
	"bytes"
	"context"
	"crypto/sha256"
	"embed"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html"
	"html/template"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"time"

	"golang.org/x/text/cases"
	"golang.org/x/text/language"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/staticurl"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/theme"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/version"

	"github.com/Masterminds/sprig/v3"
)

// FrontendDevServerURL is the URL for the Vite dev server (e.g. "http://localhost:5173").
// When non-empty, templates emit dev server URLs instead of /static/ paths.
// Set by cmd/maestro/app based on config.
var FrontendDevServerURL string

// LogoutEnabled is set to true when session-based auth (OIDC) is configured.
// Used by templates to conditionally show logout links.
var LogoutEnabled bool

// EnableOnboardingUI controls whether tenant management UI is available
// (tenant switcher in header, /tenants and /onboarding pages).
// Set by cmd/maestro/app from MAESTRO_ENABLE_ONBOARDING_UI config.
var EnableOnboardingUI bool

// AmplitudeAPIKey is the Amplitude analytics API key.
// When non-empty, the frontend initializes Amplitude tracking.
// Set by cmd/maestro/app from config.
var AmplitudeAPIKey string

//go:embed layout/*.html
var layoutFS embed.FS

//go:embed templates/logo.svg
var logoSVGTemplate string

//go:embed templates/nvidia-favicon.ico
var faviconICO []byte

// PageData is implemented by all template data passed to RenderTemplate* functions.
// The compiler enforces that every page provides a title.
type PageData interface {
	PageTitle() string
}

// PageDescriber is implemented by pages that provide supporting copy below the page title.
type PageDescriber interface {
	PageDescription() string
}

// MapPage is a map[string]any that implements PageData.
// Use it for pages that build template data dynamically.
// Templates access fields the same way as with map[string]any: {{.Key}}
type MapPage map[string]any

func (m MapPage) PageTitle() string {
	if title, ok := m["Title"].(string); ok {
		return strings.TrimSpace(title)
	}
	return ""
}

// PageDescription returns the optional supporting copy for a map-backed page.
func (m MapPage) PageDescription() string {
	if description, ok := m["PageDescription"].(string); ok {
		return strings.TrimSpace(description)
	}
	return ""
}

// RenderTemplate renders an individual template with a shared layout.
func RenderTemplate(ctx context.Context, individualFS embed.FS, individualTemplate string, w http.ResponseWriter, data PageData) {
	templates, err := template.New("maestro_htmlutil").Funcs(Funcs(ctx)).ParseFS(layoutFS, "layout/layout.html")
	if err != nil {
		http.Error(w, "failed to parse template: "+err.Error(), http.StatusInternalServerError)
		return
	}

	templates, err = templates.ParseFS(individualFS, individualTemplate)
	if err != nil {
		http.Error(w, "failed to parse template: "+err.Error(), http.StatusInternalServerError)
		return
	}

	err = templates.ExecuteTemplate(w, "base", data)
	if err != nil {
		http.Error(w, "unable to render template: "+err.Error(), http.StatusInternalServerError)
		return
	}
}

func RenderTemplateWithFuncs(ctx context.Context, individualFS embed.FS, individualTemplate string, w http.ResponseWriter, data PageData, funcs template.FuncMap) {
	mergedFuncs := Funcs(ctx)
	for k, v := range funcs {
		mergedFuncs[k] = v
	}

	templates, err := template.New("maestro_htmlutil").Funcs(mergedFuncs).ParseFS(layoutFS, "layout/layout.html")
	if err != nil {
		http.Error(w, "failed to parse template: "+err.Error(), http.StatusInternalServerError)
		return
	}

	templates, err = templates.ParseFS(individualFS, individualTemplate)
	if err != nil {
		http.Error(w, "failed to parse template: "+err.Error(), http.StatusInternalServerError)
		return
	}

	err = templates.ExecuteTemplate(w, "base", data)
	if err != nil {
		http.Error(w, "unable to render template: "+err.Error(), http.StatusInternalServerError)
		return
	}
}

func RenderTemplateBytes(ctx context.Context, individualFS embed.FS, individualTemplate string, data PageData) ([]byte, error) {
	templates, err := template.New("maestro_htmlutil").Funcs(Funcs(ctx)).ParseFS(layoutFS, "layout/layout.html")
	if err != nil {
		return nil, err
	}

	templates, err = templates.ParseFS(individualFS, individualTemplate)
	if err != nil {
		return nil, err
	}

	var page bytes.Buffer
	err = templates.ExecuteTemplate(&page, "base", data)
	if err != nil {
		return nil, err
	}

	return page.Bytes(), nil
}

func RenderTemplateBytesWithFuncs(ctx context.Context, individualFS embed.FS, individualTemplate string, data PageData, funcs template.FuncMap) ([]byte, error) {
	mergedFuncs := Funcs(ctx)
	for k, v := range funcs {
		mergedFuncs[k] = v
	}

	templates, err := template.New("maestro_htmlutil").Funcs(mergedFuncs).ParseFS(layoutFS, "layout/layout.html")
	if err != nil {
		return nil, err
	}

	templates, err = templates.ParseFS(individualFS, individualTemplate)
	if err != nil {
		return nil, err
	}

	var page bytes.Buffer
	err = templates.ExecuteTemplate(&page, "base", data)
	if err != nil {
		return nil, err
	}

	return page.Bytes(), nil
}

// RenderPartialTemplateWithFuncs renders just a specific named template without the base layout, with custom functions.
func RenderPartialTemplateWithFuncs(ctx context.Context, individualFS embed.FS, individualTemplate string, templateName string, w http.ResponseWriter, data any, funcs template.FuncMap) error {
	mergedFuncs := Funcs(ctx)
	for k, v := range funcs {
		mergedFuncs[k] = v
	}

	templates, err := template.New("maestro_partial").Funcs(mergedFuncs).ParseFS(individualFS, individualTemplate)
	if err != nil {
		return err
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := templates.ExecuteTemplate(w, templateName, data); err != nil {
		return err
	}

	return nil
}

func Funcs(ctx context.Context) template.FuncMap {
	funcs := sprig.FuncMap()
	tc := tenant.FromContext(ctx)
	themeCtx := theme.FromContext(ctx)

	funcs["darkMode"] = func() bool {
		if themeCtx == nil {
			return false
		}
		return themeCtx.IsDark()
	}

	funcs["nveThemeAttr"] = func() string {
		if themeCtx == nil {
			return "dark nvidia-sans"
		}
		return themeCtx.NveThemeAttr()
	}

	funcs["colorScheme"] = func() string {
		if themeCtx == nil {
			return string(theme.ColorSchemeDark)
		}
		return string(themeCtx.ColorScheme)
	}

	// tenantUUID returns the UUID of the primary selected tenant (stable across renames).
	// Used in sessionStorage and htmx headers for tenant isolation.
	funcs["tenantUUID"] = func() string {
		if tc == nil {
			return ""
		}
		if u := tc.PrimaryTenantUUID(); u != nil {
			return u.String()
		}
		return ""
	}

	// tenantID returns the human-readable ID of the primary selected tenant (e.g., "pdx-prod").
	// Used in URL query params for readable, shareable links.
	funcs["tenantID"] = func() string {
		if tc == nil {
			return ""
		}
		return tc.TenantID
	}

	funcs["datacenter"] = func() string {
		if tc == nil {
			return ""
		}
		return tc.Datacenter
	}
	funcs["csp"] = func() string {
		if tc == nil {
			return ""
		}
		return tc.CSP
	}
	funcs["envColor"] = func() string {
		if tc == nil {
			return ""
		}
		return tc.EnvColor
	}
	// navigation returns nav items from modules that implement RegisterUI().
	funcs["navigation"] = func() []tenant.NavItem {
		if tc == nil {
			return nil
		}
		return tc.UIRegistry().GetNavItems(tc)
	}
	// Copied links and browser context-menu navigation bypass the click handler.
	funcs["navigationItem"] = func(item tenant.NavItem) (tenant.NavItem, error) {
		path := item.Path
		tenantID := tenant.IdentifierFromContext(ctx)
		if tenantID == "" || path == "" || strings.HasPrefix(path, "#") || strings.HasPrefix(path, "/swagger/") {
			return item, nil
		}
		u, err := url.Parse(path)
		if err != nil {
			return item, fmt.Errorf("parse navigation URL: %w", err)
		}
		if u.IsAbs() || u.Host != "" {
			return item, nil
		}
		query := u.Query()
		if query.Has(tenant.QueryParam) {
			return item, nil
		}
		query.Set(tenant.QueryParam, tenantID)
		u.RawQuery = query.Encode()
		item.Path = u.String()
		return item, nil
	}

	funcs["slurmRacksConfigured"] = func() bool {
		if tc == nil {
			return false
		}
		return tc.SlurmRacksConfigured
	}
	funcs["temporalUIBaseURL"] = func() string {
		return AuthorizedTemporalUIBaseURL(ctx)
	}

	funcs["environments"] = func() []tenant.Environment {
		if tc == nil {
			return nil
		}
		return tc.Environments
	}
	funcs["hasEnvironments"] = func() bool {
		if tc == nil {
			return false
		}
		return len(tc.Environments) > 0
	}
	funcs["environmentsJSON"] = func() template.JS {
		if tc == nil || len(tc.Environments) == 0 {
			return template.JS("[]")
		}
		data, _ := json.Marshal(tc.Environments)
		return template.JS(string(data))
	}

	funcs["tenantDisplayName"] = func() string {
		if tc == nil {
			return ""
		}
		if primary := tc.PrimaryTenant(); primary != nil && primary.Tenant != nil {
			label := tenant.TenantDisplayLabel(DerefString(primary.Tenant.ID), DerefString(primary.Tenant.DisplayName))
			if label != "" {
				return label
			}
		}
		return tc.TenantID
	}
	funcs["tenantOptionsJSON"] = func() (template.JS, error) {
		if tc == nil || len(tc.TenantOptions) == 0 {
			return template.JS("[]"), nil
		}
		data, err := json.Marshal(tc.TenantOptions)
		if err != nil {
			return "", fmt.Errorf("marshal tenant options: %w", err)
		}
		return template.JS(string(data)), nil
	}

	funcs["staticBundle"] = func(filename string) string {
		// Dev mode: point source files at the Vite dev server.
		if FrontendDevServerURL != "" {
			return FrontendDevServerURL + "/" + filename
		}
		// Prod mode (or non-Vite files): use staticurl provider (manifest-backed or hash-backed)
		provider := staticurl.FromContext(ctx)
		hashedURL := provider.GetHashedURL(filename)
		return "/static/" + hashedURL
	}

	// staticEntry emits everything a page needs to load a Vite entry: the
	// stylesheets the build extracted from the entry's chunk graph, then the
	// module script itself.
	funcs["staticEntry"] = func(entry string) template.HTML {
		// Dev mode: point source files at the Vite dev server, which injects
		// component CSS through the module graph.
		if FrontendDevServerURL != "" {
			src := html.EscapeString(FrontendDevServerURL + "/" + entry)
			return template.HTML(fmt.Sprintf(`<script type="module" src="%s"></script>`, src))
		}
		provider := staticurl.FromContext(ctx)
		var b strings.Builder
		for _, css := range provider.GetStyleURLs(entry) {
			fmt.Fprintf(&b, `<link href="/static/%s" rel="stylesheet" />`, html.EscapeString(css))
		}
		fmt.Fprintf(&b, `<script type="module" src="/static/%s"></script>`, html.EscapeString(provider.GetHashedURL(entry)))
		return template.HTML(b.String())
	}

	funcs["devMode"] = func() bool {
		return FrontendDevServerURL != ""
	}
	funcs["frontendDevServerURL"] = func() string {
		return FrontendDevServerURL
	}

	funcs["renderTime"] = RenderTime
	funcs["renderDate"] = RenderDate
	funcs["anchorLink"] = AnchorLink
	funcs["pathEscape"] = url.PathEscape

	funcs["Module"] = func() string {
		return version.Module
	}
	funcs["Version"] = func() string {
		return version.Version
	}
	funcs["Revision"] = func() string {
		return version.Revision
	}

	// parseTimestamp parses RFC3339 timestamps from workspace_status.sh
	parseTimestamp := func(timestamp string) time.Time {
		if t, err := time.Parse(time.RFC3339, timestamp); err == nil {
			return t
		}
		// If parsing fails, return zero time
		return time.Time{}
	}

	funcs["CommitedTime"] = func() time.Time {
		return parseTimestamp(version.CommitTimestamp)
	}

	funcs["BuiltTime"] = func() time.Time {
		return parseTimestamp(version.Date)
	}

	funcs["logo"] = func() template.HTML {
		return template.HTML(logoSVGTemplate)
	}

	funcs["logoDataURL"] = func() template.URL {
		encoded := base64.StdEncoding.EncodeToString(faviconICO)
		return template.URL("data:image/vnd.microsoft.icon;base64," + encoded)
	}

	// SLURM-related formatting functions
	funcs["FormatSlurmState"] = FormatSlurmState
	funcs["FormatArray"] = FormatArray
	funcs["FormatSlurmPartitions"] = FormatSlurmPartitions
	funcs["FormatSlurmReservations"] = FormatSlurmReservations

	// Pointer dereferencing and value checking helpers
	// Useful for safely handling nullable fields in templates
	funcs["derefString"] = DerefString
	funcs["derefFloat"] = DerefFloat
	funcs["hasValue"] = HasValue
	funcs["toFloat64"] = ToFloat64
	funcs["mulf"] = Mulf
	funcs["divf"] = Divf
	funcs["titleCase"] = func(s any) string {
		return cases.Title(language.English).String(strings.ReplaceAll(fmt.Sprint(s), "_", " "))
	}

	funcs["badgeStatus"] = func(s any) string {
		v := fmt.Sprint(s)
		switch v {
		case "active", "activated", "passed", "success":
			return "success"
		case "failed", "error_create", "error_fatal", "conn_error", "error":
			return "error"
		case "validating", "in_progress", "conn_in_progress", "creating":
			return "warning"
		default:
			return "neutral"
		}
	}

	// marshalJS marshals data to JSON and returns it as template.JS to prevent double-encoding.
	// Use this function for embedding JSON in javascript contexts, or in <script type="application/json"> tags where the content
	// will be parsed with JSON.parse(script.textContent).
	funcs["marshalJS"] = func(v any) (template.JS, error) {
		data, err := json.Marshal(v)
		if err != nil {
			return "", err
		}
		return template.JS(data), nil
	}

	// hideNav extracts HideNav from template data to suppress navigation on pages like login
	funcs["hideNav"] = func(data any) bool {
		if data == nil {
			return false
		}
		v := reflect.ValueOf(data)
		if v.Kind() == reflect.Struct {
			field := v.FieldByName("HideNav")
			if field.IsValid() && field.Kind() == reflect.Bool {
				return field.Bool()
			}
		}
		return false
	}

	claims := token.ClaimsFromContext(ctx)

	funcs["currentUserEmail"] = func() string {
		if claims == nil {
			return ""
		}
		return claims.Email
	}

	funcs["currentUserEmailHash"] = func() string {
		if claims == nil || claims.Email == "" {
			return ""
		}
		h := sha256.Sum256([]byte(claims.Email))
		return hex.EncodeToString(h[:])
	}

	funcs["currentUserName"] = func() string {
		if claims == nil {
			return ""
		}
		return claims.Name
	}

	funcs["currentUserInitials"] = func() string {
		if claims != nil && claims.Name != "" {
			parts := strings.Fields(claims.Name)
			if len(parts) >= 2 {
				return strings.ToUpper(string([]rune(parts[0])[0:1]) + string([]rune(parts[len(parts)-1])[0:1]))
			}
			return strings.ToUpper(string([]rune(parts[0])[0:1]))
		}
		if claims != nil && claims.Email != "" {
			local := strings.SplitN(claims.Email, "@", 2)[0]
			if len([]rune(local)) >= 2 {
				return strings.ToUpper(string([]rune(local)[0:2]))
			}
			return strings.ToUpper(local)
		}
		return ""
	}

	funcs["logoutEnabled"] = func() bool { return LogoutEnabled }
	funcs["enableOnboardingUI"] = func() bool { return EnableOnboardingUI }
	funcs["amplitudeAPIKey"] = func() string { return AmplitudeAPIKey }

	// userCapabilitiesJSON returns the user's allowed scopes as window.maestroCaps
	// for client-side UI gating. Inject on pages that need it, not in layout.
	funcs["userCapabilitiesJSON"] = func() template.JS {
		caps := map[string]bool{}
		if rbac.Allowed(ctx, rbac.ScopeSiteAdmin) {
			for _, scope := range rbac.AllScopes {
				caps[scope] = true
			}
		} else if role, ok := rbac.RoleFromContext(ctx); ok {
			caps = role.Scopes
		} else {
			for _, scope := range rbac.AllScopes {
				if rbac.Allowed(ctx, scope) {
					caps[scope] = true
				}
			}
		}
		b, err := json.Marshal(caps)
		if err != nil {
			return template.JS("{}")
		}
		return template.JS(b)
	}

	// hasPermission reports whether the current user is granted the given scope.
	funcs["hasPermission"] = func(scope string) bool {
		return rbac.Allowed(ctx, scope)
	}

	funcs["pageDescription"] = func(data any) string {
		page, ok := data.(PageDescriber)
		if !ok {
			return ""
		}
		return strings.TrimSpace(page.PageDescription())
	}

	// contentLayoutType extracts ContentLayoutType from template data, with "Default" as fallback
	funcs["contentLayoutType"] = func(data any) string {
		if m, ok := data.(MapPage); ok {
			if s, ok := m["ContentLayoutType"].(string); ok {
				return s
			}
		}
		if data != nil {
			v := reflect.ValueOf(data)
			if v.Kind() == reflect.Struct {
				field := v.FieldByName("ContentLayoutType")
				if field.IsValid() && field.Kind() == reflect.String {
					return field.String()
				}
			}
		}
		return "Default"
	}

	return funcs
}

func RenderTime(t time.Time) template.HTML {
	return template.HTML(fmt.Sprintf(`<time-renderer timestamp="%s"></time-renderer>`, t.Format(time.RFC3339Nano)))
}

// RenderDate renders a date using time-renderer with format="date" for date-only display with hover tooltip
func RenderDate(t time.Time) template.HTML {
	return template.HTML(fmt.Sprintf(`<time-renderer timestamp="%s" format="date"></time-renderer>`, t.Format(time.RFC3339Nano)))
}

// FormatSlurmState formats SLURM states using the maestro-slurm-scontrol-state-tag web component
func FormatSlurmState(states []string) template.HTML {
	var tags []string
	for _, state := range states {
		tags = append(tags, fmt.Sprintf(`<maestro-slurm-scontrol-state-tag state="%s"></maestro-slurm-scontrol-state-tag>`, template.HTMLEscapeString(state)))
	}
	return template.HTML(strings.Join(tags, " "))
}

// FormatArray formats an array of strings as gray badge chips
func FormatArray(items []string) template.HTML {
	var spans []string
	for _, item := range items {
		spans = append(spans, fmt.Sprintf(`<span class="inline-flex items-center px-1.5 py-0.5 nv-badge nv-badge--color-gray">%s</span>`, template.HTMLEscapeString(item)))
	}
	return template.HTML(strings.Join(spans, " "))
}

// FormatSlurmPartitions formats an array of partition names as nve-badge elements
func FormatSlurmPartitions(partitions []string) template.HTML {
	var tags []string
	for _, partition := range partitions {
		tags = append(tags, fmt.Sprintf(`<nve-badge color="gray-denim">%s</nve-badge>`, template.HTMLEscapeString(partition)))
	}
	return template.HTML(strings.Join(tags, " "))
}

// FormatSlurmReservations formats an array of reservation names as nve-badge elements
func FormatSlurmReservations(reservations []string) template.HTML {
	var tags []string
	for _, reservation := range reservations {
		tags = append(tags, fmt.Sprintf(`<nve-badge color="gray-slate" prominence="emphasis">%s</nve-badge>`, template.HTMLEscapeString(reservation)))
	}
	return template.HTML(strings.Join(tags, " "))
}

// =============================================================================
// Template Helper Functions for Pointer Dereferencing and Value Checks
// These are useful for safely handling nullable fields in templates.
// =============================================================================

// DerefString safely dereferences a string pointer, returning empty string if nil.
// Useful in templates: {{derefString .NullableField}}
func DerefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// DerefFloat safely dereferences a float64 pointer, returning 0.0 if nil.
// Useful in templates: {{derefFloat .NullableMetric}}
func DerefFloat(f *float64) float64 {
	if f == nil {
		return 0.0
	}
	return *f
}

// HasValue checks if a value is non-nil and non-empty.
// Handles various types commonly used in templates: strings, pointers, time.Time.
// Useful in templates: {{if hasValue .OptionalField}}...{{end}}
func HasValue(v interface{}) bool {
	if v == nil {
		return false
	}
	switch val := v.(type) {
	case *string:
		return val != nil && *val != ""
	case string:
		return val != ""
	case *float64:
		return val != nil
	case *int:
		return val != nil
	case *int64:
		return val != nil
	case *time.Time:
		return val != nil && !val.IsZero()
	default:
		return true
	}
}

// ToFloat64 converts various numeric types to float64 for template math operations.
// Note: We use interface{} rather than a generic type constraint because Go's
// html/template package passes all values as interface{} to template functions.
// A generic constraint like `type Floatable interface { int | int64 | float64 }`
// would require callers to know the concrete type at compile time, which isn't
// possible with template function invocations.
func ToFloat64(v interface{}) float64 {
	switch n := v.(type) {
	case int:
		return float64(n)
	case int32:
		return float64(n)
	case int64:
		return float64(n)
	case float32:
		return float64(n)
	case float64:
		return n
	default:
		return 0
	}
}

// Mulf multiplies two numbers and returns a float64.
// Useful for percentage calculations in templates: {{mulf .Ratio 100}}
func Mulf(a, b interface{}) float64 {
	return ToFloat64(a) * ToFloat64(b)
}

// Divf divides two numbers and returns a float64, with zero-division protection.
// Useful for ratio calculations in templates: {{divf .Passed .Total}}
func Divf(a, b interface{}) float64 {
	bf := ToFloat64(b)
	if bf == 0 {
		return 0
	}
	return ToFloat64(a) / bf
}

// PreWrap HTML-escapes s and wraps it in <pre> so newlines are preserved when rendered.
// Use in templates for failure_reason or other multi-line text: {{.FailureReason | preWrap}}
// Styling belongs in the template; only the whitespace-pre-wrap class is used so long lines wrap.
func PreWrap(s string) template.HTML {
	if s == "" {
		return ""
	}
	return template.HTML("<pre>" + html.EscapeString(s) + "</pre>")
}
