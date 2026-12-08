// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package htmlutil

import (
	"bytes"
	"context"
	"embed"
	"encoding/base64"
	"encoding/json"
	"html"
	"html/template"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/staticurl"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

func TestFormatArray(t *testing.T) {
	const badge = `<span class="inline-flex items-center px-1.5 py-0.5 nv-badge nv-badge--color-gray">`
	want := badge + "plain</span> " + badge + "&lt;node&gt;</span> " + badge + "A&amp;B</span>"
	if got := string(FormatArray([]string{"plain", "<node>", "A&B"})); got != want {
		t.Errorf("FormatArray returned %q, want %q", got, want)
	}
	for _, items := range [][]string{nil, {}} {
		if got := FormatArray(items); got != "" {
			t.Errorf("FormatArray(%#v) = %q, want empty output", items, got)
		}
	}
}

func TestWriteStatusPage(t *testing.T) {
	tests := []struct {
		status      int
		title       string
		activeTiles int
	}{
		{status: http.StatusForbidden, title: "Access denied.", activeTiles: 32},
		{status: http.StatusNotFound, title: "Page not found.", activeTiles: 30},
		{status: http.StatusInternalServerError, title: "Something went wrong.", activeTiles: 35},
		{status: http.StatusServiceUnavailable, title: "Service unavailable.", activeTiles: 34},
	}

	for _, tt := range tests {
		t.Run(http.StatusText(tt.status), func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/missing", nil)
			req.Header.Set("Accept", "text/html")
			rec := httptest.NewRecorder()
			rec.Header().Set("Cache-Control", "public, max-age=3600")

			rendered, err := WriteStatusPage(rec, req, tt.status)
			if err != nil {
				t.Fatalf("WriteStatusPage() error = %v", err)
			}
			if !rendered {
				t.Fatal("WriteStatusPage() = false, want true")
			}
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d", rec.Code, tt.status)
			}
			if got := rec.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
				t.Errorf("Content-Type = %q, want text/html; charset=utf-8", got)
			}

			if got := rec.Result().Header.Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", got)
			}

			body := rec.Body.String()
			for _, want := range []string{
				`<h1 class="status-page-title">` + tt.title + `</h1>`,
				`aria-label="The number ` + strconv.Itoa(tt.status) + ` assembled from workflow task tiles"`,
				`<p class="status-page-code">` + strconv.Itoa(tt.status) + `</p>`,
			} {
				if !strings.Contains(body, want) {
					t.Errorf("rendered page missing %q", want)
				}
			}
			if got := strings.Count(body, `class="status-page-tile is-active"`); got != tt.activeTiles {
				t.Errorf("active tiles = %d, want %d", got, tt.activeTiles)
			}
		})
	}
}

func TestWriteStatusError(t *testing.T) {
	const message = "Failed to load site configuration: <script>alert(1)</script>\nquery: a < b & c > d"
	tests := []struct {
		name   string
		method string
		path   string
		accept string
		header string
		value  string
		page   bool
	}{
		{name: "browser navigation", method: http.MethodGet, path: "/page", accept: "text/html", page: true},
		{name: "API", method: http.MethodGet, path: "/api/v1/page", accept: "text/html"},
		{name: "HTMX", method: http.MethodGet, path: "/page", accept: "text/html", header: "HX-Request", value: "true"},
		{name: "background fetch", method: http.MethodGet, path: "/page", accept: "text/html", header: "Sec-Fetch-Dest", value: "empty"},
		{name: "mutation", method: http.MethodPost, path: "/page", accept: "text/html"},
		{name: "non-HTML", method: http.MethodGet, path: "/page", accept: "application/json"},
	}
	for _, status := range []int{http.StatusNotFound, http.StatusInternalServerError, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					req := httptest.NewRequest(tt.method, tt.path, nil)
					req.Header.Set("Accept", tt.accept)
					if tt.header != "" {
						req.Header.Set(tt.header, tt.value)
					}
					rec := httptest.NewRecorder()
					switch status {
					case http.StatusNotFound:
						WriteNotFound(rec, req, message)
					case http.StatusServiceUnavailable:
						WriteServiceUnavailable(rec, req, message)
					default:
						WriteInternalServerError(rec, req, message)
					}
					if rec.Code != status {
						t.Errorf("status = %d, want %d", rec.Code, status)
					}
					wantType := "text/plain; charset=utf-8"
					if tt.page {
						wantType = "text/html; charset=utf-8"
						if !strings.Contains(rec.Body.String(), statusPageDefinitions[status].description) {
							t.Errorf("missing generic NRO error page: %q", rec.Body.String())
						}
						if !strings.Contains(rec.Body.String(), html.EscapeString(message)) {
							t.Error("browser error page lost caller-provided diagnostic details")
						}
						if strings.Contains(rec.Body.String(), "<script>alert(1)</script>") {
							t.Error("caller-provided error was rendered as executable HTML")
						}
					} else if rec.Body.String() != message+"\n" {
						t.Errorf("body = %q, want caller-supplied plain-text message", rec.Body.String())
					}
					if got := rec.Header().Get("Content-Type"); got != wantType {
						t.Errorf("Content-Type = %q, want %q", got, wantType)
					}
				})
			}
		})
	}
}

func TestWriteStatusErrorWithoutMessage(t *testing.T) {
	for _, writer := range []struct {
		status         int
		defaultMessage string
		write          func(http.ResponseWriter, *http.Request)
	}{
		{status: http.StatusNotFound, defaultMessage: "Not Found", write: func(w http.ResponseWriter, r *http.Request) { WriteNotFound(w, r) }},
		{status: http.StatusInternalServerError, defaultMessage: "Internal Server Error", write: func(w http.ResponseWriter, r *http.Request) { WriteInternalServerError(w, r, "") }},
	} {
		for _, accept := range []string{"text/html", "text/plain"} {
			t.Run(http.StatusText(writer.status)+"/"+accept, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, "/page", nil)
				req.Header.Set("Accept", accept)
				rec := httptest.NewRecorder()
				writer.write(rec, req)
				if rec.Code != writer.status {
					t.Errorf("status = %d, want %d", rec.Code, writer.status)
				}
				if accept == "text/html" {
					if !strings.Contains(rec.Body.String(), statusPageDefinitions[writer.status].description) {
						t.Error("missing generic error page")
					}
					if writer.status == http.StatusNotFound {
						if !strings.Contains(rec.Body.String(), "<pre") || !strings.Contains(rec.Body.String(), writer.defaultMessage) {
							t.Error("404 page is missing its default diagnostic")
						}
					} else if strings.Contains(rec.Body.String(), "<pre") {
						t.Error("generic error page has an empty diagnostic block")
					}
				} else if got := rec.Body.String(); got != writer.defaultMessage+"\n" {
					t.Errorf("body = %q, want generic plain-text error", got)
				}
			})
		}
	}
}

func TestWriteStatusErrorWhenRenderingFails(t *testing.T) {
	// An empty filesystem forces a template failure before any response is
	// committed, exercising the final HTTP error boundary.
	original := statusPageTemplateFS
	statusPageTemplateFS = embed.FS{}
	t.Cleanup(func() { statusPageTemplateFS = original })

	for _, writer := range []struct {
		status int
		write  func(http.ResponseWriter, *http.Request, string)
	}{
		{status: http.StatusNotFound, write: func(w http.ResponseWriter, r *http.Request, message string) { WriteNotFound(w, r, message) }},
		{status: http.StatusInternalServerError, write: WriteInternalServerError},
	} {

		req := httptest.NewRequest(http.MethodGet, "/page", nil)
		req.Header.Set("Accept", "text/html")
		rec := httptest.NewRecorder()
		writer.write(rec, req, "Failed to load site configuration")
		if rec.Code != writer.status {
			t.Errorf("status = %d, want %d", rec.Code, writer.status)
		}
		if got := rec.Header().Get("Content-Type"); got != "text/plain; charset=utf-8" {
			t.Errorf("Content-Type = %q, want text/plain; charset=utf-8", got)
		}
		if got := rec.Body.String(); got != "Failed to load site configuration\n" {
			t.Errorf("body = %q, want safe plain-text error", got)
		}
	}
}

func TestWriteStatusPageHomeLinkPreservesTenant(t *testing.T) {
	tenantUUID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	tests := []struct {
		name          string
		tenantContext *tenant.TenantContext
		wantURL       string
	}{
		{name: "no tenant", wantURL: "/"},
		{name: "non-default tenant", tenantContext: &tenant.TenantContext{TenantID: "other"}, wantURL: "/?tenant=other"},
		{name: "escaped tenant", tenantContext: &tenant.TenantContext{TenantID: "ops&team +/#?"}, wantURL: "/?tenant=ops%26team+%2B%2F%23%3F"},
		{name: "UUID fallback", tenantContext: &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantUUID}}, wantURL: "/?tenant=00000000-0000-0000-0000-000000000001"},
	}
	for _, status := range []int{http.StatusForbidden, http.StatusNotFound, http.StatusInternalServerError} {
		for _, tt := range tests {
			t.Run(strconv.Itoa(status)+"/"+tt.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, "/missing?tenant=untrusted", nil)
				req.Header.Set("Accept", "text/html")
				if tt.tenantContext != nil {
					req = req.WithContext(tenant.NewContext(req.Context(), tt.tenantContext))
				}
				rec := httptest.NewRecorder()
				rendered, err := WriteStatusPage(rec, req, status)
				if err != nil {
					t.Fatalf("WriteStatusPage() error = %v", err)
				}
				if !rendered {
					t.Fatal("WriteStatusPage() = false, want true")
				}
				want := `<a href="` + tt.wantURL + `">Return home</a>`
				if !strings.Contains(html.UnescapeString(rec.Body.String()), want) {
					t.Errorf("rendered page missing home link %q", want)
				}
			})
		}
	}
}

func TestWriteStatusPagePreservesNonBrowserResponses(t *testing.T) {
	tests := []struct {
		name   string
		method string
		path   string
		accept string
		htmx   bool
		fetch  string
		status int
	}{
		{name: "non-GET request", method: http.MethodPost, path: "/missing", accept: "text/html", status: http.StatusForbidden},
		{name: "API request", method: http.MethodGet, path: "/api/v1/missing", accept: "text/html", status: http.StatusNotFound},
		{name: "non-HTML request", method: http.MethodGet, path: "/missing", accept: "application/json", status: http.StatusInternalServerError},
		{name: "HTMX request", method: http.MethodGet, path: "/missing", accept: "text/html", htmx: true, status: http.StatusNotFound},
		{name: "HTML explicitly rejected", method: http.MethodGet, path: "/missing", accept: "text/html;q=0, application/json", status: http.StatusNotFound},
		{name: "non-document browser fetch", method: http.MethodGet, path: "/missing", accept: "text/html", fetch: "empty", status: http.StatusNotFound},
		{name: "unsupported status", method: http.MethodGet, path: "/missing", accept: "text/html", status: http.StatusTeapot},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, nil)
			req.Header.Set("Accept", tt.accept)
			if tt.htmx {
				req.Header.Set("HX-Request", "true")
			}
			if tt.fetch != "" {
				req.Header.Set("Sec-Fetch-Dest", tt.fetch)
			}
			rec := httptest.NewRecorder()
			rec.Header().Set("Cache-Control", "public, max-age=3600")

			rendered, err := WriteStatusPage(rec, req, tt.status)
			if err != nil {
				t.Fatalf("WriteStatusPage() error = %v", err)
			}
			if rendered {
				t.Fatal("WriteStatusPage() = true, want false")
			}
			if got := rec.Header().Get("Cache-Control"); got != "public, max-age=3600" {
				t.Errorf("Cache-Control = %q, want original value", got)
			}
			if rec.Body.Len() != 0 {
				t.Errorf("response body = %q, want empty", rec.Body.String())
			}
			if got := rec.Header().Get("Content-Type"); got != "" {
				t.Errorf("Content-Type = %q, want empty", got)
			}
		})
	}
}

func TestNavigationLinksRetainTenantBeforeClick(t *testing.T) {
	for _, tenantID := range []string{"default&ops", "other", ""} {
		t.Run(tenantID, func(t *testing.T) {
			ctx := tenant.NewContext(context.Background(), &tenant.TenantContext{TenantID: tenantID})
			funcs := Funcs(ctx)
			funcs["staticBundle"] = func(string) string { return "" }
			formatLink := func(item tenant.NavItem) template.HTML {
				return template.HTML(`<a href="` + template.HTMLEscapeString(item.Path) + `">` + template.HTMLEscapeString(item.Label) + `</a>`)
			}
			funcs["navigation"] = func() []tenant.NavItem {
				return []tenant.NavItem{
					{Label: "Scripts", Path: "/script"},
					{Label: "Formatted Top", Path: "/formatted-top", Formatter: formatLink},
					{ID: "debug", Label: "Debug", Children: []tenant.NavItem{
						{Label: "Formatted Child", Path: "/formatted-child", Formatter: formatLink},
						{Label: "Runs", Path: "/runs?state=active#results"},
						{Label: "Explicit", Path: "/runs?tenant=configured"},
						{Label: "External", Path: "https://example.com/docs"},
						{Label: "Protocol Relative", Path: "//example.com/docs"},
						{Label: "Fragment", Path: "#results"},
						{Label: "Swagger", Path: "/swagger/index.html"},
					}},
				}
			}
			tmpl, err := template.New("layout").Funcs(funcs).ParseFS(layoutFS, "layout/layout.html")
			if err != nil {
				t.Fatal(err)
			}
			tmpl, err = tmpl.Parse(`{{define "content"}}Test{{end}}`)
			if err != nil {
				t.Fatal(err)
			}
			var page bytes.Buffer
			if err := tmpl.ExecuteTemplate(&page, "base", MapPage{"Title": "Navigation"}); err != nil {
				t.Fatal(err)
			}
			suffix := ""
			if tenantID != "" {
				suffix = "tenant=" + url.QueryEscape(tenantID)
			}
			scriptURL, runsURL := "/script", "/runs?state=active"
			if suffix != "" {
				scriptURL += "?" + suffix
				runsURL += "&" + suffix
			}
			for _, href := range []string{scriptURL, runsURL + "#results", "/runs?tenant=configured", "https://example.com/docs", "//example.com/docs", "#results", "/swagger/index.html"} {
				if !strings.Contains(page.String(), `href="`+template.HTMLEscapeString(href)+`"`) {
					t.Errorf("rendered navigation missing href %q", href)
				}
			}
			for _, path := range []string{"/formatted-top", "/formatted-child"} {
				if suffix != "" {
					path += "?" + suffix
				}
				if !strings.Contains(page.String(), `href="`+template.HTMLEscapeString(path)+`"`) {
					t.Errorf("formatted navigation missing href %q", path)
				}
			}
		})
	}
}

func TestUserCapabilitiesJSONUsesScopeChecker(t *testing.T) {
	ctx := rbac.ContextWithRole(context.Background(), rbac.RoleViewer)
	checkerCalls := 0
	ctx = rbac.ContextWithScopeChecker(ctx, func(_ context.Context, _ string) bool {
		checkerCalls++
		return true
	})

	userCapabilitiesJSON := Funcs(ctx)["userCapabilitiesJSON"].(func() template.JS)
	var got map[string]bool
	if err := json.Unmarshal([]byte(userCapabilitiesJSON()), &got); err != nil {
		t.Fatalf("unmarshal user capabilities: %v", err)
	}
	for _, scope := range rbac.AllScopes {
		if !got[scope] {
			t.Errorf("capability %q = false, want true", scope)
		}
	}
	if checkerCalls != 1 {
		t.Errorf("scope checker calls = %d, want 1", checkerCalls)
	}
}

func TestUserCapabilitiesJSONUsesCachedRoleForNonSiteAdmin(t *testing.T) {
	ctx := rbac.ContextWithRole(context.Background(), rbac.RoleMaintainer)
	checkerCalls := 0
	ctx = rbac.ContextWithScopeChecker(ctx, func(_ context.Context, scope string) bool {
		checkerCalls++
		return scope != rbac.ScopeSiteAdmin && rbac.RoleMaintainer.Scopes[scope]
	})

	userCapabilitiesJSON := Funcs(ctx)["userCapabilitiesJSON"].(func() template.JS)
	var got map[string]bool
	if err := json.Unmarshal([]byte(userCapabilitiesJSON()), &got); err != nil {
		t.Fatalf("unmarshal user capabilities: %v", err)
	}
	if !got[rbac.ScopeWorkflowAdmin] {
		t.Errorf("capability %q = false, want true", rbac.ScopeWorkflowAdmin)
	}
	if got[rbac.ScopeWorkflowTerminate] {
		t.Errorf("capability %q = true, want false", rbac.ScopeWorkflowTerminate)
	}
	if checkerCalls != 1 {
		t.Errorf("scope checker calls = %d, want 1", checkerCalls)
	}
}

func TestMapPageTitle(t *testing.T) {
	tests := []struct {
		name string
		page MapPage
		want string
	}{
		{
			name: "returns title",
			page: MapPage{"Title": "My Page"},
			want: "My Page",
		},
		{
			name: "trims whitespace",
			page: MapPage{"Title": "  My Page  "},
			want: "My Page",
		},
		{
			name: "missing title key",
			page: MapPage{},
			want: "",
		},
		{
			name: "non-string title value",
			page: MapPage{"Title": 42},
			want: "",
		},
		{
			name: "nil map",
			page: MapPage(nil),
			want: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.page.PageTitle()
			if got != tt.want {
				t.Errorf("PageTitle() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestPageDescription(t *testing.T) {
	funcs := Funcs(context.Background())
	pageDescription := funcs["pageDescription"].(func(any) string)

	tests := []struct {
		name string
		page any
		want string
	}{
		{
			name: "returns map page description",
			page: MapPage{"PageDescription": "  Supporting copy  "},
			want: "Supporting copy",
		},
		{
			name: "missing description",
			page: MapPage{"Title": "My Page"},
			want: "",
		},
		{
			name: "page without description support",
			page: "not a page",
			want: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := pageDescription(tt.page); got != tt.want {
				t.Errorf("pageDescription() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSharedPageHeader(t *testing.T) {
	tests := []struct {
		name                      string
		definitions               string
		want                      []string
		wantTitleRowActions       bool
		wantDescriptionRowActions bool
	}{
		{
			name: "description badges and actions",
			definitions: `
				{{define "content"}}Content{{end}}
				{{define "titleBadges"}}<nve-badge>Badge</nve-badge>{{end}}
				{{define "pageActions"}}<nve-button>Action</nve-button>{{end}}
				{{define "pageMetadata"}}<span>Metadata</span>{{end}}
			`,
			want: []string{
				`<nve-page style="--gap: 0">`,
				`<h1 nve-text="heading xl semibold">Page title</h1>`,
				`<nve-badge>Badge</nve-badge>`,
				`<nve-button>Action</nve-button>`,
				`<span>Metadata</span>`,
				`<p nve-text="body muted">Supporting copy</p>`,
			},
			wantTitleRowActions: true,
		},
		{
			name: "description row actions keep metadata on title row",
			definitions: `
				{{define "content"}}Content{{end}}
				{{define "pageDescriptionActions"}}<nve-button>Action</nve-button>{{end}}
				{{define "pageMetadata"}}<span>Metadata</span>{{end}}
			`,
			want: []string{
				`data-testid="page-title-row"`,
				`data-testid="page-description-row"`,
				`<nve-button>Action</nve-button>`,
				`<span>Metadata</span>`,
			},
			wantDescriptionRowActions: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			funcs := Funcs(context.Background())
			funcs["staticBundle"] = func(string) string { return "" }
			tmpl, err := template.New("layout").Funcs(funcs).ParseFS(layoutFS, "layout/layout.html")
			if err != nil {
				t.Fatal(err)
			}
			tmpl, err = tmpl.Parse(tt.definitions)
			if err != nil {
				t.Fatal(err)
			}

			var page bytes.Buffer
			data := MapPage{"Title": "Page title", "PageDescription": "Supporting copy"}
			if err := tmpl.ExecuteTemplate(&page, "base", data); err != nil {
				t.Fatal(err)
			}
			for _, want := range tt.want {
				if !strings.Contains(page.String(), want) {
					t.Errorf("rendered page missing %q", want)
				}
			}
			if strings.Contains(tt.definitions, `define "pageMetadata"`) {
				metadataIndex := strings.Index(page.String(), `<span>Metadata</span>`)
				descriptionRowIndex := strings.Index(page.String(), `data-testid="page-description-row"`)
				if metadataIndex >= descriptionRowIndex {
					t.Error("metadata rendered below the title row")
				}
				if count := strings.Count(page.String(), `<span>Metadata</span>`); count != 1 {
					t.Errorf("metadata rendered %d times, want 1", count)
				}
			}
			if tt.wantTitleRowActions {
				titleRowIndex := strings.Index(page.String(), `data-testid="page-title-row"`)
				actionIndex := strings.Index(page.String(), `<nve-button>Action</nve-button>`)
				descriptionRowIndex := strings.Index(page.String(), `data-testid="page-description-row"`)
				if titleRowIndex >= actionIndex || actionIndex >= descriptionRowIndex {
					t.Errorf("title row actions rendered outside the title row")
				}
			}
			if tt.wantDescriptionRowActions {
				metadataIndex := strings.Index(page.String(), `<span>Metadata</span>`)
				descriptionRowIndex := strings.Index(page.String(), `data-testid="page-description-row"`)
				actionIndex := strings.Index(page.String(), `<nve-button>Action</nve-button>`)
				if metadataIndex >= descriptionRowIndex || descriptionRowIndex >= actionIndex {
					t.Errorf("metadata, description row, and actions rendered in the wrong order")
				}
			}
		})
	}
}

func TestTenantOptionsJSONReturnsEscapedOptions(t *testing.T) {
	tenantUUID := uuid.New()
	ctx := tenant.NewContext(context.Background(), &tenant.TenantContext{
		TenantOptions: []tenant.TenantOption{
			{
				UUID:        tenantUUID.String(),
				ID:          `pdx-"prod"`,
				DisplayName: `NVIDIA "DGX" Cloud`,
				Label:       `pdx-"prod" - NVIDIA "DGX" Cloud`,
				QueryValue:  `pdx-"prod"`,
				Status:      string(tenantstore.TenantStatusActive),
			},
		},
	})

	funcs := Funcs(ctx)
	tenantOptionsJSON := funcs["tenantOptionsJSON"].(func() (template.JS, error))
	got, err := tenantOptionsJSON()
	if err != nil {
		t.Fatalf("tenantOptionsJSON() error = %v", err)
	}
	if !strings.Contains(string(got), `pdx-\"prod\"`) {
		t.Fatalf("tenantOptionsJSON() = %q, want quoted tenant ID in JSON", got)
	}
}

func TestContentLayoutType(t *testing.T) {
	funcs := Funcs(context.Background())
	contentLayoutType := funcs["contentLayoutType"].(func(any) string)

	tests := []struct {
		name string
		data any
		want string
	}{
		{
			name: "MapPage with ContentLayoutType set",
			data: MapPage{"ContentLayoutType": "None"},
			want: "None",
		},
		{
			name: "MapPage without ContentLayoutType defaults to Default",
			data: MapPage{"Title": "My Page"},
			want: "Default",
		},
		{
			name: "MapPage with non-string ContentLayoutType defaults to Default",
			data: MapPage{"ContentLayoutType": 42},
			want: "Default",
		},
		{
			name: "non-MapPage type defaults to Default",
			data: "not a map",
			want: "Default",
		},
		{
			name: "nil defaults to Default",
			data: nil,
			want: "Default",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := contentLayoutType(tt.data)
			if got != tt.want {
				t.Errorf("contentLayoutType() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestTenantDisplayNameIncludesIDAndDisplayName(t *testing.T) {
	tenantUUID := uuid.New()
	tenantID := "pdx-prod"
	displayName := "NVIDIA DGX Cloud"
	ctx := tenant.NewContext(context.Background(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenantUUID},
		TenantID:        tenantID,
		TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
			tenantUUID: {
				Tenant: &tenantstore.Tenant{
					UUID:        tenantUUID,
					ID:          &tenantID,
					DisplayName: &displayName,
				},
			},
		},
	})

	funcs := Funcs(ctx)
	tenantDisplayName := funcs["tenantDisplayName"].(func() string)
	if got := tenantDisplayName(); got != "pdx-prod - NVIDIA DGX Cloud" {
		t.Errorf("tenantDisplayName() = %q", got)
	}
}

// fakeManifest is a staticurl.ManifestLookup with a fixed set of outputs.
type fakeManifest struct {
	styleFiles []string
	gotEntry   string
}

func (f *fakeManifest) GetOutputFile(filename string) string {
	return "assets/" + filename
}

func (f *fakeManifest) GetStyleFiles(entry string) []string {
	f.gotEntry = entry
	return f.styleFiles
}

// fakeHashLookup stands in for the non-Vite fallback, which these tests never
// reach.
type fakeHashLookup struct{}

func (f *fakeHashLookup) GetFileHash(filename string) string {
	return ""
}

func styleProviderContext(styleFiles []string) context.Context {
	manifest := &fakeManifest{styleFiles: styleFiles}
	return staticurl.NewContext(
		context.Background(),
		staticurl.NewManifestProvider(manifest, &fakeHashLookup{}),
	)
}

func TestStaticEntryLinksChunkStylesheetsWithItsScript(t *testing.T) {
	manifest := &fakeManifest{styleFiles: []string{
		"assets/crosshair-plugin-abc123.css",
		"assets/chart-legend-def456.css",
	}}
	ctx := staticurl.NewContext(
		context.Background(),
		staticurl.NewManifestProvider(manifest, &fakeHashLookup{}),
	)

	staticEntry := Funcs(ctx)["staticEntry"].(func(string) template.HTML)

	const entry = "operator_dashboard_charts.tsx"
	got := string(staticEntry(entry))
	want := `<link href="/static/assets/crosshair-plugin-abc123.css" rel="stylesheet" />` +
		`<link href="/static/assets/chart-legend-def456.css" rel="stylesheet" />` +
		`<script type="module" src="/static/assets/operator_dashboard_charts.tsx"></script>`
	if got != want {
		t.Errorf("staticEntry() = %q, want %q", got, want)
	}
	if manifest.gotEntry != entry {
		t.Errorf("GetStyleFiles entry = %q, want %q", manifest.gotEntry, entry)
	}
}

func TestStaticEntryEmitsModuleScript(t *testing.T) {
	ctx := styleProviderContext(nil)

	staticEntry, ok := Funcs(ctx)["staticEntry"].(func(string) template.HTML)
	if !ok {
		t.Fatal("staticEntry is not a func(string) template.HTML")
	}

	got := string(staticEntry("operator_dashboard_charts.tsx"))
	want := `<script type="module" src="/static/assets/operator_dashboard_charts.tsx"></script>`
	if got != want {
		t.Errorf("staticEntry() = %q, want %q", got, want)
	}
}

func TestStaticEntryDevModePointsAtVite(t *testing.T) {
	// The dev server injects component CSS through the module graph, so the
	// entry emits the script alone.
	previous := FrontendDevServerURL
	FrontendDevServerURL = "http://localhost:5173"
	t.Cleanup(func() { FrontendDevServerURL = previous })

	ctx := styleProviderContext([]string{"assets/crosshair-plugin-abc123.css"})

	staticEntry := Funcs(ctx)["staticEntry"].(func(string) template.HTML)
	got := string(staticEntry("operator_dashboard_charts.tsx"))
	want := `<script type="module" src="http://localhost:5173/operator_dashboard_charts.tsx"></script>`
	if got != want {
		t.Errorf("staticEntry() = %q, want %q", got, want)
	}
}

func TestStaticEntryDevModeEscapesSrcAttribute(t *testing.T) {
	previous := FrontendDevServerURL
	FrontendDevServerURL = `http://localhost:5173?token="x"`
	t.Cleanup(func() { FrontendDevServerURL = previous })

	staticEntry := Funcs(context.Background())["staticEntry"].(func(string) template.HTML)
	got := string(staticEntry("operator_dashboard_charts.tsx"))
	want := `<script type="module" src="http://localhost:5173?token=&#34;x&#34;/operator_dashboard_charts.tsx"></script>`
	if got != want {
		t.Errorf("staticEntry() = %q, want %q", got, want)
	}
}

func TestFaviconUsesOfficialArtworkForEveryTenant(t *testing.T) {
	contexts := map[string]context.Context{
		"without tenant": context.Background(),
		"default":        tenant.NewContext(context.Background(), &tenant.TenantContext{}),
		"orange":         tenant.NewContext(context.Background(), &tenant.TenantContext{EnvColor: "#ff9900"}),
		"blue":           tenant.NewContext(context.Background(), &tenant.TenantContext{EnvColor: "#0099ff"}),
	}
	for name, ctx := range contexts {
		t.Run(name, func(t *testing.T) {
			icon := Funcs(ctx)["logoDataURL"].(func() template.URL)()
			const prefix = "data:image/vnd.microsoft.icon;base64,"
			if !strings.HasPrefix(string(icon), prefix) {
				t.Fatal("favicon must use the official ICO directly")
			}
			content, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(string(icon), prefix))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(content, faviconICO) {
				t.Fatal("favicon artwork changed")
			}
		})
	}
}
