package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

type Server struct {
	store     *Store
	cfg       Config
	compactor *compactor
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError emits the uniform error envelope: {"error": {"code", "message", ...}}.
func writeError(w http.ResponseWriter, status int, code, message string, extra map[string]any) {
	e := map[string]any{"code": code, "message": message}
	for k, v := range extra {
		e[k] = v
	}
	writeJSON(w, status, map[string]any{"error": e})
}

// writeErr maps a store sentinel error to its status + machine code.
func writeErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error(), nil)
	case errors.Is(err, ErrAlreadyExists):
		writeError(w, http.StatusConflict, "already_exists", err.Error(), nil)
	case errors.Is(err, ErrLeaseHeld):
		writeError(w, http.StatusConflict, "lease_held", err.Error(), nil)
	case errors.Is(err, ErrNoLease):
		writeError(w, http.StatusLocked, "no_lease", err.Error(), nil)
	case errors.Is(err, ErrVersionConflict):
		writeError(w, http.StatusPreconditionFailed, "version_conflict", err.Error(), nil)
	case errors.Is(err, ErrBadTaskStatus):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
	case errors.Is(err, ErrNotClaimant):
		writeError(w, http.StatusConflict, "not_claimant", err.Error(), nil)
	case errors.Is(err, ErrNotClaimable):
		writeError(w, http.StatusConflict, "not_claimable", err.Error(), nil)
	case errors.Is(err, ErrDeleted):
		writeError(w, http.StatusConflict, "deleted", err.Error(), nil)
	case errors.Is(err, ErrConfirmMismatch):
		writeError(w, http.StatusBadRequest, "confirm_mismatch", err.Error(),
			map[string]any{"hint": `pass confirm equal to the document's exact slug (e.g. {"confirm":"my-doc"})`})
	case errors.Is(err, ErrFolioNotEmpty):
		writeError(w, http.StatusConflict, "folio_not_empty", err.Error(),
			map[string]any{"hint": "delete or cascade the folio's files first"})
	case errors.Is(err, ErrNoWorkspace):
		writeError(w, http.StatusNotFound, "unknown_workspace", err.Error(), nil)
	case errors.Is(err, ErrBadWorkspace):
		writeError(w, http.StatusBadRequest, "bad_workspace", err.Error(), nil)
	case errors.Is(err, ErrBadCursor):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
	case errors.Is(err, ErrCursorScopeMismatch):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
	default:
		writeError(w, http.StatusInternalServerError, "internal", err.Error(), nil)
	}
}

// auth wraps a handler with the configured admission check. Bearer tokens take
// precedence when present. Without them, REQUIRE_ACTOR accepts any nonblank
// X-Actor value; this is attribution on a trusted network, not authentication.
func (s *Server) auth(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ws, confined := s.cfg.DefaultWorkspace, false
		if len(s.cfg.APITokens) > 0 {
			tok := r.Header.Get("Authorization")
			const p = "Bearer "
			if len(tok) <= len(p) || tok[:len(p)] != p {
				writeError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing bearer token", nil)
				return
			}
			bound, ok := s.cfg.APITokens[tok[len(p):]]
			if !ok {
				writeError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing bearer token", nil)
				return
			}
			// A token confined to a workspace pins it, and X-Workspace cannot
			// override that — the header is caller-supplied, so honouring it here
			// would reduce the boundary to a suggestion. Unconfined tokens (no
			// ":workspace" suffix) leave the choice to the caller.
			if bound != "" {
				ws, confined = bound, true
			} else if sel := workspaceSelector(r); sel != "" {
				ws = sel
			}
		} else {
			if s.cfg.RequireActor && strings.TrimSpace(r.Header.Get("X-Actor")) == "" {
				writeError(w, http.StatusBadRequest, "actor_required",
					"X-Actor header required (the entity making this request)", nil)
				return
			}
			if sel := workspaceSelector(r); sel != "" {
				ws = sel
			}
		}
		_, route, _ := strings.Cut(r.Pattern, " ") // "GET /docs/{id}" -> "/docs/{id}"
		annotateSpan(r.Context(), attribute.String("http.route", route),
			attribute.String("tracker.workspace", ws),
			attribute.String("tracker.actor", strings.TrimSpace(r.Header.Get("X-Actor"))))
		if !validWorkspace(ws) {
			writeError(w, http.StatusBadRequest, "bad_workspace", ErrBadWorkspace.Error(),
				map[string]any{"workspace": ws})
			return
		}

		// Pin a connection to this workspace for the request. Every Store call
		// below rides on it, and the RLS policies key off the setting it carries.
		ctx, release, err := s.store.Scoped(r.Context(), ws)
		if err != nil {
			if errors.Is(err, ErrNoWorkspace) {
				writeError(w, http.StatusNotFound, "unknown_workspace", ErrNoWorkspace.Error(),
					map[string]any{"workspace": ws})
				return
			}
			writeError(w, http.StatusServiceUnavailable, "unavailable", "could not open a database connection", nil)
			return
		}
		defer release()

		ctx = context.WithValue(ctx, reqWSKey{}, reqWS{name: ws, confined: confined})
		ctx = context.WithValue(ctx, reqReleaseKey{}, release)
		w.Header().Set("X-Workspace", ws)
		h(w, r.WithContext(ctx))
	}
}

type reqReleaseKey struct{}

func releaseAuthConn(ctx context.Context) {
	if rel, ok := ctx.Value(reqReleaseKey{}).(func()); ok && rel != nil {
		rel()
	}
}

// reqWS records which workspace the request resolved to and whether that came
// from a confined token. The MCP layer needs both to decide whether a per-call
// workspace override is allowed.
type reqWS struct {
	name     string
	confined bool
}

type reqWSKey struct{}

// workspaceSelector reads the caller's requested workspace. The X-Workspace
// header wins; ?workspace= is honoured as a fallback because the MCP tools take
// a per-call `workspace` argument and the /fleet routes already read the query
// param, so a reader that passed ?workspace= silently got the default workspace
// back with a 200 — a wrong answer that looked like a right one. Neither form
// can widen a confined token; that check stays above.
func workspaceSelector(r *http.Request) string {
	if hdr := strings.TrimSpace(r.Header.Get("X-Workspace")); hdr != "" {
		return hdr
	}
	return strings.TrimSpace(r.URL.Query().Get("workspace"))
}

func requestWorkspace(ctx context.Context) reqWS {
	v, _ := ctx.Value(reqWSKey{}).(reqWS)
	return v
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.db.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "unhealthy", "postgres unreachable", map[string]any{"version": appVersion()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "version": appVersion()})
}

func (s *Server) versionInfo(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"version": appVersion()})
}

// actor returns the entity performing a mutating request, from the required
// X-Actor header. On a missing/blank value it writes a 400 and returns false.
func (s *Server) actor(w http.ResponseWriter, r *http.Request) (string, bool) {
	a := strings.TrimSpace(r.Header.Get("X-Actor"))
	if a == "" {
		writeError(w, http.StatusBadRequest, "actor_required",
			"X-Actor header required (the entity performing this action)", nil)
		return "", false
	}
	return a, true
}

// pageParams reads ?limit=&offset= with sane defaults/caps.
func pageParams(r *http.Request) (limit, offset int) {
	limit, offset = 50, 0
	if n, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && n > 0 {
		limit = n
	}
	if limit > 200 {
		limit = 200
	}
	if n, err := strconv.Atoi(r.URL.Query().Get("offset")); err == nil && n > 0 {
		offset = n
	}
	return
}

func badRequest(w http.ResponseWriter, msg string) {
	writeError(w, http.StatusBadRequest, "bad_request", msg, nil)
}

func rejectUnknownQueryParams(w http.ResponseWriter, r *http.Request, allowed ...string) bool {
	allowMap := make(map[string]bool, len(allowed))
	for _, a := range allowed {
		allowMap[a] = true
	}
	for k := range r.URL.Query() {
		if !allowMap[k] {
			msg := fmt.Sprintf("unrecognised query parameter %q; accepted parameters are: %s", k, strings.Join(allowed, ", "))
			writeError(w, http.StatusBadRequest, "bad_request", msg, nil)
			return true
		}
	}
	return false
}

// withMeta merges add into a (possibly empty) metadata blob.
func withMeta(raw json.RawMessage, add map[string]any) json.RawMessage {
	m := map[string]any{}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &m)
	}
	for k, v := range add {
		m[k] = v
	}
	b, _ := json.Marshal(m)
	return b
}

// docID reads the document id/slug from the route, accepting both the single
// segment {id} and the multi-segment {rest...} wildcard (so folio-file slugs like
// "myfolio/file.md", which contain a '/', resolve at /docs/...).
func docID(r *http.Request) string {
	if id := r.PathValue("id"); id != "" {
		return id
	}
	return r.PathValue("rest")
}

// --- list views (the agent plane: token-shaped projections of a doc list) ---
//
// view=summary (default) trims each doc to the fields you browse by; view=table
// is a columnar {cols, rows} shape that emits each key once instead of per row
// (≈10× smaller for a big list); view=full returns whole Document objects.

var tableCols = []string{"slug", "title", "kind", "tags", "kb", "v", "age", "del"}

func kb(b int64) float64 { return math.Round(float64(b)/1024.0*10) / 10 }

// age renders a compact relative timestamp ("5h", "2d") for the dense table view.
func age(t time.Time) string {
	d := time.Since(t)
	switch {
	case d < time.Minute:
		return "now"
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd", int(d.Hours()/24))
	}
}

func summaryView(docs []Document) []map[string]any {
	out := make([]map[string]any, len(docs))
	for i, d := range docs {
		m := map[string]any{
			"id": d.ID, "slug": d.Slug, "title": d.Title, "kind": d.Kind,
			"tags": d.Tags, "size_bytes": d.SizeBytes, "version": d.Version,
			"updated_at": d.UpdatedAt,
		}
		if d.ContentKey != "" && !isTextType(d.ContentType) {
			m["content_type"] = d.ContentType // attachments only; text is the default
		}
		if d.DeletedAt != nil {
			m["deleted_at"] = d.DeletedAt
			m["deleted_by"] = d.DeletedBy
		}
		out[i] = m
	}
	return out
}

func tableView(docs []Document) map[string]any {
	rows := make([][]any, len(docs))
	for i, d := range docs {
		rows[i] = []any{d.Slug, d.Title, d.Kind, strings.Join(d.Tags, ","), kb(d.SizeBytes), d.Version, age(d.UpdatedAt), d.Deleted()}
	}
	return map[string]any{"cols": tableCols, "rows": rows}
}

// listView renders docs according to ?view, using listKey ("documents"/"folios"/
// "files") for the object-bearing modes. The caller adds count/total/paging.
func listView(r *http.Request, listKey string, docs []Document) map[string]any {
	switch r.URL.Query().Get("view") {
	case "full":
		return map[string]any{listKey: docs}
	case "table":
		return tableView(docs)
	default: // summary
		return map[string]any{listKey: summaryView(docs)}
	}
}

// docEnvelope is the canonical single-document response: the document plus a
// short-lived content URL and live lock state (null when unlocked).
func (s *Server) docEnvelope(r *http.Request, doc *Document) map[string]any {
	resp := map[string]any{"document": doc, "content_url": nil, "lock": nil}
	if doc.ContentKey != "" {
		if u, err := s.store.PresignGet(r.Context(), doc.ContentKey, 15*time.Minute); err == nil {
			resp["content_url"] = u
		}
	}
	if l, live, err := s.store.GetLease(r.Context(), doc.ID); err == nil && live {
		resp["lock"] = map[string]any{"owner": l.Owner, "expires_at": l.ExpiresAt}
	}
	return resp
}

// serveBlob streams a content blob for either backend. It goes through the
// store rather than straight to disk or the bucket because a compacted blob
// may live inside a pack. Only content keys are served; packs and
// dictionaries are internal.
func (s *Server) serveBlob(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/blobs/")
	if !contentKeyRe.MatchString(key) {
		http.NotFound(w, r)
		return
	}
	rc, err := s.store.GetContent(r.Context(), key)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer rc.Close()
	// Blob URLs carry no content type of their own, so the browser would sniff
	// one; never let uploaded HTML run with this origin's access.
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "sandbox")
	// Files, minio objects and unpacked blobs are all ReadSeekers, so ServeContent
	// gives range requests and content sniffing for every backend.
	if rs, ok := rc.(io.ReadSeeker); ok {
		// minio's GetObject is lazy — a missing key surfaces on the first seek or
		// read, not above. Probe with a seek so an unknown hash 404s here instead
		// of 500ing from inside ServeContent.
		if _, err := rs.Seek(0, io.SeekStart); err != nil {
			http.NotFound(w, r)
			return
		}
		http.ServeContent(w, r, key, time.Time{}, rs)
		return
	}
	if _, err := io.Copy(w, rc); err != nil {
		log.Printf("serve blob %s: %v", key, err)
	}
}

// --- documents ---

func (s *Server) createDoc(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	var in struct {
		Slug        string          `json:"slug"`
		Title       string          `json:"title"`
		Kind        string          `json:"kind"`
		Tags        []string        `json:"tags"`
		Metadata    json.RawMessage `json:"metadata"`
		Content     *string         `json:"content"`
		ContentB64  *string         `json:"content_base64"`
		ContentType string          `json:"content_type"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Slug == "" {
		badRequest(w, "json body with non-empty 'slug' required")
		return
	}
	content, err := contentArgs(in.Content, in.ContentB64)
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	content, ctype := seedContent(content, in.ContentB64 != nil, in.ContentType, in.Slug)
	doc, err := s.store.CreateDocument(r.Context(), in.Slug, in.Title, in.Kind, in.Tags, in.Metadata, content, ctype, actor)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, withEmbed(map[string]any{"document": doc}, doc, requestWorkspace(r.Context()).name))
}

func (s *Server) listDocs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, offset := pageParams(r)
	query := q.Get("q")
	deleted := q.Get("deleted")
	if deleted == "" {
		deleted = "exclude"
	}
	if deleted != "exclude" && deleted != "only" && deleted != "include" {
		badRequest(w, "deleted must be exclude|only|include")
		return
	}
	docs, total, err := s.store.ListDocuments(r.Context(), query, q.Get("kind"), q.Get("tag"), q.Get("mode"), deleted, limit, offset)
	if err != nil {
		writeErr(w, err)
		return
	}
	resp := listView(r, "documents", docs)
	resp["count"], resp["total"], resp["limit"], resp["offset"] = len(docs), total, limit, offset
	resp["deleted"] = deleted
	// Don't let a silently-AND'd multi-word query look like an empty store.
	if total == 0 && len(strings.Fields(query)) > 1 && q.Get("mode") != "plain" {
		resp["hint"] = `0 results — multi-word queries match ALL terms by default. Try fewer words, "a quoted phrase", or "a OR b".`
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) getDoc(w http.ResponseWriter, r *http.Request) {
	doc, err := s.store.GetDocument(r.Context(), docID(r))
	if errors.Is(err, ErrNotFound) {
		// Multi-segment fallbacks: an exact slug always wins, but when nothing
		// matches, ".../raw" streams the prefix's bytes and ".../lock" reports
		// its lease — so folio-file slugs get the same sub-routes as {id}.
		if rest := r.PathValue("rest"); rest != "" {
			// Order matters: ".../revisions/{n}/raw" also ends in "/raw", so it
			// has to be tested before the plain-content case or a revision read
			// would stream the current bytes instead.
			if base, version, ok := cutRevisionRaw(rest); ok {
				s.rawRevisionID(w, r, base, version)
				return
			}
			if base, ok := strings.CutSuffix(rest, "/revisions"); ok {
				s.listRevisionsID(w, r, base)
				return
			}
			if base, ok := strings.CutSuffix(rest, "/raw"); ok {
				s.streamContent(w, r, base)
				return
			}
			if base, ok := strings.CutSuffix(rest, "/lock"); ok {
				s.lockStatus(w, r, base)
				return
			}
		}
		writeError(w, http.StatusNotFound, "not_found", "no document with that id or slug",
			map[string]any{"hint": "folio files are addressable by full slug (/docs/myfolio/file.md) or at /folios/{slug}/files/{filename}"})
		return
	}
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, s.docEnvelope(r, doc))
}

// patchDoc mutates labels only — tags and/or metadata (and optionally title) —
// without rewriting content. No lease and no version bump: tags/metadata are
// labels, not content. Requires X-Actor for attribution.
func (s *Server) patchDoc(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	var in struct {
		Tags       []string        `json:"tags"`
		AddTags    []string        `json:"add_tags"`
		RemoveTags []string        `json:"remove_tags"`
		Metadata   json.RawMessage `json:"metadata"`
		Title      *string         `json:"title"`
		Kind       *string         `json:"kind"`
	}
	// Strict, so a field this endpoint cannot apply is refused rather than
	// dropped. PATCH used to accept {"content": ...}, return 200, echo back a
	// content_url and content_hash for the *old* bytes, and change nothing —
	// indistinguishable from a successful write unless the caller re-read the
	// document. Content is written by PUT, which takes a lease and If-Match.
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		if strings.Contains(err.Error(), "unknown field \"content\"") {
			badRequest(w, "PATCH does not write content — use PUT /docs/{id} with If-Match "+
				"and a lease. PATCH takes tags / add_tags / remove_tags / metadata / title / kind.")
			return
		}
		badRequest(w, "json body required (tags / add_tags / remove_tags / metadata / title / kind): "+err.Error())
		return
	}
	// A decoder reads one JSON value and stops, so `{"add_tags":[..]} {"content":..}`
	// would otherwise apply the tags, discard the content and answer 200 — the
	// very no-op this endpoint is being made to refuse.
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		badRequest(w, "body must be a single JSON object")
		return
	}
	doc, err := s.store.PatchDocument(r.Context(), docID(r), DocPatch{
		Tags: in.Tags, AddTags: in.AddTags, RemoveTags: in.RemoveTags,
		Metadata: in.Metadata, Title: in.Title, Kind: in.Kind,
	}, actor)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, s.docEnvelope(r, doc))
}

// listTags returns the whole tag vocabulary with counts.
func (s *Server) listTags(w http.ResponseWriter, r *http.Request) {
	tags, err := s.store.ListTags(r.Context())
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tags": tags, "count": len(tags)})
}

// putDoc writes content. Headers: X-Actor (must hold the lease), X-Lease-Token,
// If-Match (the integer base version, optimistic CAS).
func (s *Server) putDoc(w http.ResponseWriter, r *http.Request) {
	owner, ok := s.actor(w, r)
	if !ok {
		return
	}
	token := r.Header.Get("X-Lease-Token")
	baseVersion, err := strconv.Atoi(r.Header.Get("If-Match"))
	if err != nil {
		badRequest(w, "If-Match header must be the integer base version")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<20))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeError(w, http.StatusRequestEntityTooLarge, "request_too_large",
				fmt.Sprintf("body exceeds the %d-byte limit", mbe.Limit), nil)
			return
		}
		badRequest(w, "could not read body")
		return
	}
	ctype := r.Header.Get("Content-Type")
	if ctype == "" {
		ctype = "text/markdown"
	}
	doc, err := s.store.WriteContent(r.Context(), docID(r), owner, token, baseVersion, ctype, body)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, withEmbed(map[string]any{"document": doc}, doc, requestWorkspace(r.Context()).name))
}

// rawDoc streams a document's content bytes (same-origin; the UI uses this).
func (s *Server) rawDoc(w http.ResponseWriter, r *http.Request) {
	s.streamContent(w, r, r.PathValue("id"))
}

func (s *Server) streamContent(w http.ResponseWriter, r *http.Request, idOrSlug string) {
	doc, err := s.store.GetDocument(r.Context(), idOrSlug)
	if err != nil {
		writeErr(w, err)
		return
	}
	if doc.ContentKey == "" {
		writeError(w, http.StatusNotFound, "no_content", "document has no content yet", nil)
		return
	}
	rc, err := s.store.GetContent(r.Context(), doc.ContentKey)
	if err != nil {
		writeErr(w, err)
		return
	}
	defer rc.Close()
	setContentHeaders(w, doc.ContentType, doc.Slug)
	_, _ = io.Copy(w, rc)
}

// listRevisions returns a document's version history (newest first).
func (s *Server) listRevisions(w http.ResponseWriter, r *http.Request) {
	s.listRevisionsID(w, r, docID(r))
}

func (s *Server) listRevisionsID(w http.ResponseWriter, r *http.Request, id string) {
	revs, err := s.store.DocRevisions(r.Context(), id)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"revisions": revs, "count": len(revs)})
}

// cutRevisionRaw splits "myfolio/file.md/revisions/3/raw" into its slug and
// version. A {rest...} wildcard has to end its pattern, so multi-segment slugs
// cannot reach the {id} sub-routes and are dispatched by suffix instead — the
// same shape lockDocRest already uses for POST and DELETE.
func cutRevisionRaw(rest string) (string, int, bool) {
	base, ok := strings.CutSuffix(rest, "/raw")
	if !ok {
		return "", 0, false
	}
	i := strings.LastIndex(base, "/revisions/")
	if i < 0 {
		return "", 0, false
	}
	version, err := strconv.Atoi(base[i+len("/revisions/"):])
	if err != nil {
		return "", 0, false
	}
	return base[:i], version, true
}

// rawRevision streams the content bytes of a specific past version.
func (s *Server) rawRevision(w http.ResponseWriter, r *http.Request) {
	version, err := strconv.Atoi(r.PathValue("version"))
	if err != nil {
		badRequest(w, "version must be an integer")
		return
	}
	s.rawRevisionID(w, r, docID(r), version)
}

func (s *Server) rawRevisionID(w http.ResponseWriter, r *http.Request, id string, version int) {
	key, ctype, err := s.store.RevisionContent(r.Context(), id, version)
	if err != nil {
		writeErr(w, err)
		return
	}
	if key == "" {
		writeError(w, http.StatusNotFound, "no_content", "that revision has no content", nil)
		return
	}
	rc, err := s.store.GetContent(r.Context(), key)
	if err != nil {
		writeErr(w, err)
		return
	}
	defer rc.Close()
	setContentHeaders(w, ctype, "")
	_, _ = io.Copy(w, rc)
}

// --- folios (collections; a folio is a kind=folio doc, members carry folio:<slug>) ---

func folioTag(slug string) string { return "folio:" + slug }

// folioTags is the tag set a folio member is created with: membership first,
// then whatever the caller asked for. Callers used to have no way to pass tags
// here at all, so a create had to be followed by a retag_doc — and tags handed
// to the create landed in metadata, where nothing queries them. The folio tag
// leads and the union dedupes, so passing it explicitly is harmless.
func folioTags(folioSlug string, tags []string) []string {
	return addTags([]string{folioTag(folioSlug)}, tags)
}

func (s *Server) listFolios(w http.ResponseWriter, r *http.Request) {
	limit, offset := pageParams(r)
	folios, total, err := s.store.ListDocuments(r.Context(), "", "folio", "", "", "exclude", limit, offset)
	if err != nil {
		writeErr(w, err)
		return
	}
	resp := listView(r, "folios", folios)
	resp["count"], resp["total"], resp["limit"], resp["offset"] = len(folios), total, limit, offset
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) createFolio(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	var in struct {
		Slug        string `json:"slug"`
		Title       string `json:"title"`
		Description string `json:"description"`
		Public      bool   `json:"public"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Slug == "" {
		badRequest(w, "json body with non-empty 'slug' required")
		return
	}
	meta := withMeta(nil, map[string]any{"description": in.Description, "public": in.Public})
	title := in.Title
	if title == "" {
		title = in.Description
	}
	doc, err := s.store.CreateDocument(r.Context(), in.Slug, title, "folio", nil, meta, nil, "", actor)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"folio": doc})
}

func (s *Server) getFolio(w http.ResponseWriter, r *http.Request) {
	folio, err := s.store.GetDocument(r.Context(), r.PathValue("slug"))
	if err != nil {
		writeErr(w, err)
		return
	}
	limit, offset := pageParams(r)
	files, total, err := s.store.ListDocuments(r.Context(), "", "", folioTag(folio.Slug), "", "exclude", limit, offset)
	if err != nil {
		writeErr(w, err)
		return
	}
	resp := listView(r, "files", files)
	resp["folio"], resp["count"], resp["total"], resp["limit"], resp["offset"] = folio, len(files), total, limit, offset
	writeJSON(w, http.StatusOK, resp)
}

// createFolioFile adds a document to a folio, applying the folio: tag and the
// <folio>/<filename> slug convention server-side, so callers don't have to know it.
func (s *Server) createFolioFile(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	folioSlug := r.PathValue("slug")
	folio, err := s.store.GetDocument(r.Context(), folioSlug)
	if err != nil {
		writeErr(w, err)
		return
	}
	if folio.Kind != "folio" {
		writeError(w, http.StatusBadRequest, "not_a_folio", "'"+folioSlug+"' is not a folio", nil)
		return
	}
	if folio.Deleted() {
		writeError(w, http.StatusConflict, "deleted", "folio is soft-deleted; restore it first", nil)
		return
	}
	var in struct {
		Filename    string          `json:"filename"`
		Title       string          `json:"title"`
		Kind        string          `json:"kind"`
		Tags        []string        `json:"tags"`
		Content     *string         `json:"content"`
		ContentB64  *string         `json:"content_base64"`
		ContentType string          `json:"content_type"`
		Metadata    json.RawMessage `json:"metadata"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Filename == "" {
		badRequest(w, "json body with non-empty 'filename' required")
		return
	}
	kind := in.Kind
	if kind == "" {
		kind = "note"
	}
	title := in.Title
	if title == "" {
		title = in.Filename
	}
	meta := withMeta(in.Metadata, map[string]any{"filename": in.Filename, "folio": folio.Slug})
	content, err := contentArgs(in.Content, in.ContentB64)
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	content, ctype := seedContent(content, in.ContentB64 != nil, in.ContentType, in.Filename)
	doc, err := s.store.CreateDocument(r.Context(), folio.Slug+"/"+in.Filename, title, kind,
		folioTags(folio.Slug, in.Tags), meta, content, ctype, actor)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, withEmbed(map[string]any{"document": doc}, doc, requestWorkspace(r.Context()).name))
}

// getFolioFile addresses a folio member by name (so files whose slug contains a
// '/' are reachable without their UUID).
func (s *Server) getFolioFile(w http.ResponseWriter, r *http.Request) {
	doc, err := s.store.GetDocument(r.Context(), r.PathValue("slug")+"/"+r.PathValue("filename"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, s.docEnvelope(r, doc))
}

func (s *Server) rawFolioFile(w http.ResponseWriter, r *http.Request) {
	s.streamContent(w, r, r.PathValue("slug")+"/"+r.PathValue("filename"))
}

// --- locks (leases) ---

func (s *Server) acquireLock(w http.ResponseWriter, r *http.Request) {
	s.acquireLockID(w, r, r.PathValue("id"))
}

func (s *Server) acquireLockID(w http.ResponseWriter, r *http.Request, id string) {
	owner, ok := s.actor(w, r)
	if !ok {
		return
	}
	var in struct {
		Reason     string `json:"reason"`
		TTLSeconds int    `json:"ttl_seconds"`
		LeaseToken string `json:"lease_token"`
	}
	_ = json.NewDecoder(r.Body).Decode(&in)
	ttl := time.Duration(in.TTLSeconds) * time.Second
	if ttl <= 0 {
		ttl = 60 * time.Second
	}
	lease, err := s.store.AcquireLease(r.Context(), id, owner, in.Reason, ttl, in.LeaseToken)
	if errors.Is(err, ErrLeaseHeld) {
		writeError(w, http.StatusConflict, "lease_held", "document is locked by another actor",
			map[string]any{"held_by": lease.Owner, "expires_at": lease.ExpiresAt})
		return
	}
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"lock": lease})
}

func (s *Server) getLock(w http.ResponseWriter, r *http.Request) {
	s.lockStatus(w, r, r.PathValue("id"))
}

func (s *Server) lockStatus(w http.ResponseWriter, r *http.Request, id string) {
	lease, live, err := s.store.GetLease(r.Context(), id)
	if err != nil {
		writeErr(w, err)
		return
	}
	if lease == nil || !live {
		writeJSON(w, http.StatusOK, map[string]any{"locked": false, "lock": nil})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"locked": true, "lock": lease})
}

func (s *Server) releaseLock(w http.ResponseWriter, r *http.Request) {
	s.releaseLockID(w, r, r.PathValue("id"))
}

func (s *Server) releaseLockID(w http.ResponseWriter, r *http.Request, id string) {
	token := r.Header.Get("X-Lease-Token")
	if token == "" {
		badRequest(w, "X-Lease-Token header required")
		return
	}
	if err := s.store.ReleaseLease(r.Context(), id, token); err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"released": true})
}

// lockDocRest routes POST/DELETE /docs/{rest...} — the wildcard can only sit at
// the end of a pattern, so ".../lock" (and soft-delete/restore) on a multi-segment
// slug is dispatched by suffix here instead of by a route.
func (s *Server) lockDocRest(w http.ResponseWriter, r *http.Request) {
	rest := r.PathValue("rest")
	if base, ok := strings.CutSuffix(rest, "/lock"); ok {
		if r.Method == http.MethodDelete {
			s.releaseLockID(w, r, base)
			return
		}
		s.acquireLockID(w, r, base)
		return
	}
	if r.Method == http.MethodPost {
		if base, ok := strings.CutSuffix(rest, "/soft-delete"); ok {
			s.softDeleteID(w, r, base)
			return
		}
		if base, ok := strings.CutSuffix(rest, "/restore"); ok {
			s.restoreDocID(w, r, base)
			return
		}
		writeError(w, http.StatusNotFound, "not_found",
			"unknown action — use /docs/{slug}/lock, /soft-delete, or /restore", nil)
		return
	}
	// DELETE /docs/{multi-segment-slug} → hard delete
	s.hardDeleteID(w, r, rest)
}

func (s *Server) softDeleteDoc(w http.ResponseWriter, r *http.Request) {
	s.softDeleteID(w, r, docID(r))
}

func (s *Server) softDeleteID(w http.ResponseWriter, r *http.Request, id string) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	var in struct {
		Cascade bool `json:"cascade"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&in)
	doc, err := s.store.SoftDeleteDocument(r.Context(), id, actor, in.Cascade)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"document": doc, "soft_deleted": true})
}

func (s *Server) restoreDoc(w http.ResponseWriter, r *http.Request) {
	s.restoreDocID(w, r, docID(r))
}

func (s *Server) restoreDocID(w http.ResponseWriter, r *http.Request, id string) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	doc, err := s.store.RestoreDocument(r.Context(), id, actor)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"document": doc, "restored": true})
}

func (s *Server) hardDeleteDoc(w http.ResponseWriter, r *http.Request) {
	s.hardDeleteID(w, r, docID(r))
}

// hardDeleteConfirm reads the mandatory slug confirmation from JSON body,
// X-Confirm-Slug header, or ?confirm= — in that preference order.
func hardDeleteConfirm(r *http.Request) (confirm string, cascade bool) {
	confirm = strings.TrimSpace(r.Header.Get("X-Confirm-Slug"))
	if c := r.URL.Query().Get("confirm"); c != "" {
		confirm = c
	}
	cascade = r.URL.Query().Get("cascade") == "true"
	if r.Body != nil {
		var in struct {
			Confirm string `json:"confirm"`
			Cascade bool   `json:"cascade"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&in); err == nil {
			if in.Confirm != "" {
				confirm = in.Confirm
			}
			if in.Cascade {
				cascade = true
			}
		}
	}
	return confirm, cascade
}

func (s *Server) hardDeleteID(w http.ResponseWriter, r *http.Request, id string) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	confirm, cascade := hardDeleteConfirm(r)
	if confirm == "" {
		writeError(w, http.StatusBadRequest, "confirm_required",
			"hard delete requires confirm equal to the document's exact slug",
			map[string]any{"hint": `send {"confirm":"<slug>"} in the body, or X-Confirm-Slug / ?confirm=`})
		return
	}
	doc, err := s.store.HardDeleteDocument(r.Context(), id, confirm, actor, cascade)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"hard_deleted": true,
		"document": map[string]any{
			"id": doc.ID, "slug": doc.Slug, "title": doc.Title, "kind": doc.Kind,
		},
	})
}

// --- tasks ---

func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	if status != "" && status != "open" && status != "claimed" && status != "done" && status != "failed" {
		badRequest(w, "invalid status")
		return
	}
	limit, offset := pageParams(r)
	tasks, total, err := s.store.ListTasks(r.Context(), status, limit, offset)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"tasks":  tasks,
		"count":  len(tasks),
		"total":  total,
		"limit":  limit,
		"offset": offset,
	})
}

func (s *Server) getTask(w http.ResponseWriter, r *http.Request) {
	task, err := s.store.GetTask(r.Context(), r.PathValue("id"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": task})
}

func (s *Server) createTask(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	var in struct {
		Title   string          `json:"title"`
		Payload json.RawMessage `json:"payload"`
	}
	_ = json.NewDecoder(r.Body).Decode(&in)
	task, err := s.store.CreateTask(r.Context(), in.Title, in.Payload, actor)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"task": task})
}

func (s *Server) claimTask(w http.ResponseWriter, r *http.Request) {
	worker, ok := s.actor(w, r)
	if !ok {
		return
	}
	task, err := s.store.ClaimNextTask(r.Context(), worker, s.cfg.TaskClaimTTL)
	if errors.Is(err, ErrNotFound) {
		writeJSON(w, http.StatusOK, map[string]any{"task": nil})
		return
	}
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": task})
}

// claimTaskByID claims one specific task (vs. /tasks/claim's FIFO next).
func (s *Server) claimTaskByID(w http.ResponseWriter, r *http.Request) {
	worker, ok := s.actor(w, r)
	if !ok {
		return
	}
	task, err := s.store.ClaimTask(r.Context(), r.PathValue("id"), worker, s.cfg.TaskClaimTTL)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": task})
}

func (s *Server) completeTask(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	var in struct {
		Status string          `json:"status"`
		Result json.RawMessage `json:"result"`
	}
	_ = json.NewDecoder(r.Body).Decode(&in)
	task, err := s.store.CompleteTask(r.Context(), r.PathValue("id"), in.Status, in.Result, actor)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": task})
}

// --- actors ---

// --- workspaces ---

func (s *Server) listWorkspaces(w http.ResponseWriter, r *http.Request) {
	all, err := s.store.ListWorkspaces(r.Context())
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workspaces": all, "count": len(all)})
}

func (s *Server) createWorkspace(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	var in struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Name == "" {
		badRequest(w, "json body with non-empty 'name' required")
		return
	}
	ws, err := s.store.CreateWorkspace(r.Context(), in.Name, in.Description, actor)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"workspace": ws})
}

func (s *Server) listActors(w http.ResponseWriter, r *http.Request) {
	actors, err := s.store.ListActors(r.Context())
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"actors": actors, "count": len(actors)})
}

func (s *Server) actorActivity(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if n, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && n > 0 && n <= 500 {
		limit = n
	}
	items, err := s.store.ActorActivity(r.Context(), r.PathValue("name"), limit)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"activity": items, "count": len(items)})
}

// --- changes ---

func (s *Server) changesContext(r *http.Request) (context.Context, func(), error) {
	ctx := r.Context()
	ws := strings.TrimSpace(r.URL.Query().Get("workspace"))
	if ws == "" || ws == requestWorkspace(ctx).name {
		return ctx, func() {}, nil
	}
	return s.scopeOverride(ctx, ws)
}

func writeChangesScopeError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrBadWorkspace) || errors.Is(err, ErrNoWorkspace) {
		writeErr(w, err)
		return
	}
	writeError(w, http.StatusForbidden, "workspace_forbidden", err.Error(), nil)
}

func (s *Server) listChanges(w http.ResponseWriter, r *http.Request) {
	if rejectUnknownQueryParams(w, r, "kind", "limit", "since", "workspace") {
		return
	}
	ctx, release, err := s.changesContext(r)
	if err != nil {
		writeChangesScopeError(w, err)
		return
	}
	defer release()

	since := strings.TrimSpace(r.URL.Query().Get("since"))
	limit := 100
	if str := r.URL.Query().Get("limit"); str != "" {
		if n, err := strconv.Atoi(str); err == nil && n > 0 {
			limit = n
		}
	}

	kinds := normalizeKinds(r.URL.Query()["kind"])

	events, nextCursor, err := s.store.ListEvents(ctx, since, kinds, limit)
	if err != nil {
		writeErr(w, err)
		return
	}
	if events == nil {
		events = []Event{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"count":       len(events),
		"events":      events,
		"next_cursor": nextCursor,
	})
}

func (s *Server) streamChanges(w http.ResponseWriter, r *http.Request) {
	if rejectUnknownQueryParams(w, r, "kind", "since", "workspace") {
		return
	}
	releaseAuthConn(r.Context())

	reqWS := requestWorkspace(r.Context()).name
	if reqWS == "" {
		reqWS = "default"
	}
	overrideWS := strings.TrimSpace(r.URL.Query().Get("workspace"))

	useOverride := overrideWS != "" && overrideWS != reqWS
	targetWS := reqWS
	if useOverride {
		targetWS = overrideWS
	}

	// Validate workspace override BEFORE writing any headers
	if useOverride {
		_, releasePoll, err := s.scopeOverride(r.Context(), targetWS)
		if err != nil {
			writeChangesScopeError(w, err)
			return
		}
		releasePoll()
	}

	kinds := normalizeKinds(r.URL.Query()["kind"])
	reqHash := kindsHash(kinds)

	since := strings.TrimSpace(r.URL.Query().Get("since"))
	if since == "" {
		since = strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	}
	if since != "" {
		parsed, err := parseCursor(since)
		if err != nil {
			writeErr(w, err)
			return
		}
		if parsed.Workspace != targetWS || parsed.KindsHash != reqHash {
			writeErr(w, fmt.Errorf("%w: cursor scope (%s, %s) does not match request scope (%s, %s)",
				ErrCursorScopeMismatch, parsed.Workspace, parsed.KindsHash, targetWS, reqHash))
			return
		}
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "internal", "streaming unsupported", nil)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	rc := http.NewResponseController(w)

	sendErrorFrame := func(errMsg string) {
		_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		payload, _ := json.Marshal(map[string]string{"error": errMsg})
		_, _ = fmt.Fprintf(w, "event: error\ndata: %s\n\n", payload)
		flusher.Flush()
	}

	// Internal 1s poll inside the SSE handler. Not LISTEN/NOTIFY. Simpler, no connection-pool interaction.
	// LISTEN/NOTIFY can be used here in the future as an optimization seam.
	pollTicker := time.NewTicker(1 * time.Second)
	defer pollTicker.Stop()

	pingTicker := time.NewTicker(25 * time.Second)
	defer pingTicker.Stop()

	consecutiveFailures := 0

	fetchAndSend := func() bool {
		var pollCtx context.Context
		var releasePoll func() = func() {}
		var err error

		if useOverride {
			pollCtx, releasePoll, err = s.scopeOverride(r.Context(), targetWS)
		} else {
			pollCtx, releasePoll, err = s.store.Scoped(r.Context(), targetWS)
		}
		if err != nil {
			consecutiveFailures++
			if consecutiveFailures >= 3 {
				sendErrorFrame(err.Error())
				return false
			}
			return true
		}
		events, nextCursor, err := s.store.ListEvents(pollCtx, since, kinds, 100)
		releasePoll()
		if err != nil {
			consecutiveFailures++
			if consecutiveFailures >= 3 {
				sendErrorFrame(err.Error())
				return false
			}
			return true
		}

		consecutiveFailures = 0
		// A filtered read can move the cursor without returning events; keep
		// that progress so the next poll doesn't rescan the skipped rows.
		if len(events) == 0 {
			since = nextCursor
			return true
		}
		for _, ev := range events {
			b, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			evCursor := eventCursor(ev, kinds)
			_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if _, err := fmt.Fprintf(w, "id: %s\ndata: %s\n\n", evCursor, b); err != nil {
				return false
			}
			flusher.Flush()
		}
		since = nextCursor
		return true
	}

	if !fetchAndSend() {
		return
	}

	for {
		select {
		case <-r.Context().Done():
			return
		case <-pollTicker.C:
			if !fetchAndSend() {
				return
			}
		case <-pingTicker.C:
			_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}
