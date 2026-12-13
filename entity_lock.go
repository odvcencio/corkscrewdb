package corkscrewdb

import (
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/odvcencio/gotreesitter"
	"github.com/odvcencio/gotreesitter/grammars"
)

// DefaultEntityLockTTL is the default lease duration when TTL <= 0.
const DefaultEntityLockTTL = 30 * time.Second

// CodeEntity describes an AST-extracted definition (function, method, type,
// class, etc.) within a source file.
type CodeEntity struct {
	Key           string `json:"key"`
	Kind          string `json:"kind"`
	Name          string `json:"name"`
	QualifiedName string `json:"qualified_name"`
	NodeType      string `json:"node_type,omitempty"`
	Language      string `json:"language,omitempty"`
	FilePath      string `json:"file_path"`
	StartByte     uint32 `json:"start_byte"`
	EndByte       uint32 `json:"end_byte"`
	NameStartByte uint32 `json:"name_start_byte,omitempty"`
	NameEndByte   uint32 `json:"name_end_byte,omitempty"`
	StartLine     uint32 `json:"start_line"`
	EndLine       uint32 `json:"end_line"`
	Source        string `json:"source,omitempty"`
}

func normalizeEntityFilePath(p string) string {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return ""
	}
	slashed := strings.ReplaceAll(trimmed, "\\", "/")
	clean := path.Clean(slashed)
	if clean == "." || clean == "/" {
		return ""
	}
	return filepath.ToSlash(clean)
}

func buildLineStarts(src []byte) []uint32 {
	starts := make([]uint32, 1, 64)
	starts[0] = 0
	for i, b := range src {
		if b == '\n' {
			starts = append(starts, uint32(i+1))
		}
	}
	return starts
}

func lineForByte(lineStarts []uint32, offset uint32) uint32 {
	if len(lineStarts) == 0 {
		return 1
	}
	idx := sort.Search(len(lineStarts), func(i int) bool {
		return lineStarts[i] > offset
	})
	if idx <= 0 {
		return 1
	}
	return uint32(idx)
}

// ExtractCodeEntities parses src using gotreesitter (language auto-detected from
// filePath) and extracts language-neutral AST definition entities with stable
// keys, qualified names, byte spans, and 1-based line numbers.
func ExtractCodeEntities(filePath string, src []byte) ([]CodeEntity, error) {
	cleanPath := normalizeEntityFilePath(filePath)
	if cleanPath == "" || len(src) == 0 {
		return nil, nil
	}
	entry := grammars.DetectLanguage(cleanPath)
	if entry == nil {
		return nil, nil
	}
	tree, err := entry.Parse(src)
	if tree != nil {
		defer tree.Release()
	}
	if err != nil {
		return nil, err
	}

	spans := gotreesitter.ExtractDefinitionSpans(tree)
	if len(spans) == 0 && entry.TagsQuery != "" {
		var opts []gotreesitter.TaggerOption
		if entry.TokenSourceFactory != nil {
			lang := entry.Language()
			opts = append(opts, gotreesitter.WithTaggerTokenSourceFactory(func(source []byte) gotreesitter.TokenSource {
				return entry.TokenSourceFactory(source, lang)
			}))
		}
		if tg, tgErr := gotreesitter.NewTagger(entry.Language(), entry.TagsQuery, opts...); tgErr == nil {
			tags := tg.TagTree(tree)
			for _, tag := range tags {
				if !strings.HasPrefix(tag.Kind, "definition.") {
					continue
				}
				spans = append(spans, gotreesitter.DefinitionSpan{
					Lang:          entry.Name,
					Kind:          strings.TrimPrefix(tag.Kind, "definition."),
					Name:          tag.Name,
					StartByte:     tag.Range.StartByte,
					EndByte:       tag.Range.EndByte,
					NameStartByte: tag.NameRange.StartByte,
					NameEndByte:   tag.NameRange.EndByte,
				})
			}
		}
	}
	if len(spans) == 0 {
		return nil, nil
	}

	// Sort outer/earlier definitions before inner/later definitions so container
	// qualification can walk an ancestor stack cleanly.
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].StartByte != spans[j].StartByte {
			return spans[i].StartByte < spans[j].StartByte
		}
		if spans[i].EndByte != spans[j].EndByte {
			return spans[i].EndByte > spans[j].EndByte
		}
		return spans[i].NameStartByte < spans[j].NameStartByte
	})

	lineStarts := buildLineStarts(src)
	entities := make([]CodeEntity, 0, len(spans))
	stack := make([]CodeEntity, 0, 8)
	keyCounts := make(map[string]int, len(spans))

	for _, sp := range spans {
		start := sp.StartByte
		end := sp.EndByte
		if int(start) > len(src) {
			start = uint32(len(src))
		}
		if int(end) > len(src) {
			end = uint32(len(src))
		}
		if end < start {
			end = start
		}

		kind := strings.TrimSpace(sp.Kind)
		if kind == "" {
			kind = "symbol"
		}
		name := strings.TrimSpace(sp.Name)
		if name == "" {
			name = fmt.Sprintf("anon_B%d", start)
		}

		// Pop stack entries that do not strictly enclose this span.
		// Equal StartByte/EndByte ranges are sibling declarations, not parent/child.
		for len(stack) > 0 {
			top := stack[len(stack)-1]
			strictlyEnclosed := top.StartByte <= start && end <= top.EndByte &&
				!(top.StartByte == start && top.EndByte == end)
			if strictlyEnclosed {
				break
			}
			stack = stack[:len(stack)-1]
		}

		qualName := name
		if len(stack) > 0 {
			parent := stack[len(stack)-1]
			if parent.QualifiedName != "" && parent.Name != name {
				qualName = parent.QualifiedName + "." + name
			}
		}

		startLine := lineForByte(lineStarts, start)
		endOffset := end
		if endOffset > start {
			endOffset--
		}
		endLine := lineForByte(lineStarts, endOffset)

		baseKey := kind + ":" + qualName
		key := baseKey
		if keyCounts[baseKey] > 0 {
			key = fmt.Sprintf("%s@L%d", baseKey, startLine)
			if keyCounts[key] > 0 {
				key = fmt.Sprintf("%s@B%d", baseKey, start)
			}
		}
		keyCounts[baseKey]++
		keyCounts[key]++

		lang := strings.TrimSpace(sp.Lang)
		if lang == "" {
			lang = entry.Name
		}

		ce := CodeEntity{
			Key:           key,
			Kind:          kind,
			Name:          name,
			QualifiedName: qualName,
			NodeType:      sp.NodeType,
			Language:      lang,
			FilePath:      cleanPath,
			StartByte:     start,
			EndByte:       end,
			NameStartByte: sp.NameStartByte,
			NameEndByte:   sp.NameEndByte,
			StartLine:     startLine,
			EndLine:       endLine,
			Source:        string(src[start:end]),
		}
		entities = append(entities, ce)
		stack = append(stack, ce)
	}
	return entities, nil
}

// ResolveCodeEntityAtOffset resolves the tightest AST definition entity
// enclosing byteOffset in filePath/src.
func ResolveCodeEntityAtOffset(filePath string, src []byte, byteOffset uint32) (CodeEntity, bool, error) {
	entities, err := ExtractCodeEntities(filePath, src)
	if err != nil || len(entities) == 0 {
		return CodeEntity{}, false, err
	}
	var best CodeEntity
	found := false
	for _, ent := range entities {
		if ent.StartByte <= byteOffset && byteOffset < ent.EndByte {
			if !found || (ent.EndByte-ent.StartByte) <= (best.EndByte-best.StartByte) {
				best = ent
				found = true
			}
		}
	}
	return best, found, nil
}

// EntityLockRequest describes a request to acquire an exclusive lease on an
// AST code entity (or whole file when Entity is "" or "*").
type EntityLockRequest struct {
	FilePath  string
	Entity    string
	Source    []byte
	StartByte uint32
	EndByte   uint32
	Owner     string
	TTL       time.Duration
}

// EntityLease represents an active exclusive lease on a code entity or file.
type EntityLease struct {
	LeaseID    string    `json:"lease_id"`
	FilePath   string    `json:"file_path"`
	Entity     string    `json:"entity"`
	Kind       string    `json:"kind,omitempty"`
	Language   string    `json:"language,omitempty"`
	StartByte  uint32    `json:"start_byte,omitempty"`
	EndByte    uint32    `json:"end_byte,omitempty"`
	StartLine  uint32    `json:"start_line,omitempty"`
	EndLine    uint32    `json:"end_line,omitempty"`
	Owner      string    `json:"owner"`
	AcquiredAt time.Time `json:"acquired_at"`
	ExpiresAt  time.Time `json:"expires_at"`
}

// EntityLockConflictError is returned when Acquire conflicts with an active
// lease held by a different owner. It unwraps to ErrEntityLocked.
type EntityLockConflictError struct {
	RequestedFile   string
	RequestedEntity string
	Holder          EntityLease
}

func (e *EntityLockConflictError) Error() string {
	return fmt.Sprintf("corkscrewdb: entity %q in %s is locked by %q (lease=%s, held=%q, bytes=[%d,%d), lines=%d-%d, expires=%s)",
		e.RequestedEntity, e.RequestedFile, e.Holder.Owner, e.Holder.LeaseID, e.Holder.Entity,
		e.Holder.StartByte, e.Holder.EndByte, e.Holder.StartLine, e.Holder.EndLine,
		e.Holder.ExpiresAt.UTC().Format(time.RFC3339))
}

func (e *EntityLockConflictError) Unwrap() error { return ErrEntityLocked }

// EntityLockManager coordinates AST-level per-entity leases across source
// files so concurrent agents can work on independent functions/types in the
// same file without whole-file contention.
type EntityLockManager struct {
	mu        sync.Mutex
	leases    map[string]EntityLease // leaseID -> lease
	byFile    map[string][]string    // filePath -> active leaseIDs
	seq       uint64
	lastSweep time.Time
	nowFn     func() time.Time
}

// NewEntityLockManager constructs a standalone concurrency-safe EntityLockManager.
func NewEntityLockManager() *EntityLockManager {
	return &EntityLockManager{
		leases: make(map[string]EntityLease),
		byFile: make(map[string][]string),
		nowFn:  time.Now,
	}
}

func (m *EntityLockManager) now() time.Time {
	if m.nowFn != nil {
		return m.nowFn().UTC()
	}
	return time.Now().UTC()
}

func (m *EntityLockManager) pruneExpiredLocked(now time.Time) {
	if len(m.leases) > 64 && !now.Before(m.lastSweep) && now.Sub(m.lastSweep) < time.Second {
		return
	}
	for id, lease := range m.leases {
		if !lease.ExpiresAt.After(now) {
			m.removeLeaseLocked(id)
		}
	}
	m.lastSweep = now
}

func (m *EntityLockManager) pruneFileExpiredLocked(filePath string, now time.Time) {
	ids := m.byFile[filePath]
	for i := len(ids) - 1; i >= 0; i-- {
		id := ids[i]
		if lease, ok := m.leases[id]; ok && !lease.ExpiresAt.After(now) {
			m.removeLeaseLocked(id)
		}
	}
}

func (m *EntityLockManager) removeLeaseLocked(leaseID string) {
	lease, ok := m.leases[leaseID]
	if !ok {
		return
	}
	delete(m.leases, leaseID)
	ids := m.byFile[lease.FilePath]
	for i, existingID := range ids {
		if existingID == leaseID {
			ids[i] = ids[len(ids)-1]
			ids = ids[:len(ids)-1]
			break
		}
	}
	if len(ids) == 0 {
		delete(m.byFile, lease.FilePath)
	} else {
		m.byFile[lease.FilePath] = ids
	}
}

func resolveRequestedEntity(cleanPath string, req EntityLockRequest) (entityKey, kind, lang string, startByte, endByte, startLine, endLine uint32, err error) {
	entity := strings.TrimSpace(req.Entity)
	startByte = req.StartByte
	endByte = req.EndByte
	if endByte < startByte {
		return "", "", "", 0, 0, 0, 0, fmt.Errorf("corkscrewdb: invalid byte span [%d, %d): end_byte must be >= start_byte", startByte, endByte)
	}
	if len(req.Source) > 0 && endByte > uint32(len(req.Source)) {
		return "", "", "", 0, 0, 0, 0, fmt.Errorf("corkscrewdb: end_byte %d exceeds source length %d", endByte, len(req.Source))
	}

	if len(req.Source) > 0 {
		entities, parseErr := ExtractCodeEntities(cleanPath, req.Source)
		if parseErr != nil {
			return "", "", "", 0, 0, 0, 0, fmt.Errorf("corkscrewdb: parse %s for entity lock: %w", cleanPath, parseErr)
		}
		if entity == "" && endByte > startByte {
			// Byte-range lock request: find tightest enclosing AST entity if one covers [startByte, endByte).
			var best *CodeEntity
			for i := range entities {
				ent := &entities[i]
				if ent.StartByte <= startByte && endByte <= ent.EndByte {
					if best == nil || (ent.EndByte-ent.StartByte) <= (best.EndByte-best.StartByte) {
						best = ent
					}
				}
			}
			if best != nil {
				return best.Key, best.Kind, best.Language, best.StartByte, best.EndByte, best.StartLine, best.EndLine, nil
			}
			lineStarts := buildLineStarts(req.Source)
			endOff := endByte
			if endOff > startByte {
				endOff--
			}
			return fmt.Sprintf("span:%d-%d", startByte, endByte), "span", "", startByte, endByte,
				lineForByte(lineStarts, startByte), lineForByte(lineStarts, endOff), nil
		}
		hasGrammar := grammars.DetectLanguage(cleanPath) != nil
		if entity != "" && entity != "*" && (len(entities) > 0 || hasGrammar) {
			if matched, ok, matchErr := matchCodeEntity(entities, entity); matchErr != nil {
				return "", "", "", 0, 0, 0, 0, matchErr
			} else if ok {
				return matched.Key, matched.Kind, matched.Language, matched.StartByte, matched.EndByte, matched.StartLine, matched.EndLine, nil
			}
			return "", "", "", 0, 0, 0, 0, fmt.Errorf("corkscrewdb: entity %q not found in %s", entity, cleanPath)
		}
		if (entity == "" || entity == "*") && len(req.Source) > 0 {
			lineStarts := buildLineStarts(req.Source)
			endOff := uint32(len(req.Source))
			if endOff > 0 {
				endOff--
			}
			return "*", "file", "", 0, uint32(len(req.Source)), 1, lineForByte(lineStarts, endOff), nil
		}
	}

	if entity == "" {
		if endByte > startByte {
			entity = fmt.Sprintf("span:%d-%d", startByte, endByte)
			kind = "span"
		} else {
			entity = "*"
			kind = "file"
		}
	}
	return entity, kind, lang, startByte, endByte, startLine, endLine, nil
}

func matchCodeEntity(entities []CodeEntity, target string) (CodeEntity, bool, error) {
	for _, ent := range entities {
		if ent.Key == target {
			return ent, true, nil
		}
	}
	var qualMatches []CodeEntity
	for _, ent := range entities {
		if ent.QualifiedName == target {
			qualMatches = append(qualMatches, ent)
		}
	}
	if len(qualMatches) == 1 {
		return qualMatches[0], true, nil
	}
	if len(qualMatches) > 1 {
		keys := make([]string, len(qualMatches))
		for i, m := range qualMatches {
			keys[i] = m.Key
		}
		return CodeEntity{}, false, fmt.Errorf("corkscrewdb: ambiguous entity %q (candidates: %s)", target, strings.Join(keys, ", "))
	}
	var nameMatches []CodeEntity
	for _, ent := range entities {
		if ent.Name == target {
			nameMatches = append(nameMatches, ent)
		}
	}
	if len(nameMatches) == 1 {
		return nameMatches[0], true, nil
	}
	if len(nameMatches) > 1 {
		keys := make([]string, len(nameMatches))
		for i, m := range nameMatches {
			keys[i] = m.Key
		}
		return CodeEntity{}, false, fmt.Errorf("corkscrewdb: ambiguous entity %q (candidates: %s)", target, strings.Join(keys, ", "))
	}
	return CodeEntity{}, false, nil
}

func entityBaseName(entity string) string {
	if idx := strings.IndexByte(entity, ':'); idx >= 0 && idx+1 < len(entity) {
		prefix := entity[:idx]
		if prefix != "span" {
			return entity[idx+1:]
		}
	}
	return entity
}

func leasesConflict(reqEntity string, reqStart, reqEnd uint32, held EntityLease) bool {
	if reqEntity == "*" || held.Entity == "*" {
		return true
	}
	if reqEntity == held.Entity {
		return true
	}
	if reqEnd > reqStart && held.EndByte > held.StartByte {
		if reqStart < held.EndByte && held.StartByte < reqEnd {
			return true
		}
		return false
	}
	// If either side locked by logical entity name without Source/byte spans,
	// conflict when normalized qualified/base names refer to the same symbol.
	if reqEntity != "" && held.Entity != "" && !strings.HasPrefix(reqEntity, "span:") && !strings.HasPrefix(held.Entity, "span:") {
		reqBase := entityBaseName(reqEntity)
		heldBase := entityBaseName(held.Entity)
		if reqBase == heldBase || strings.HasSuffix(heldBase, "."+reqBase) || strings.HasSuffix(reqBase, "."+heldBase) {
			return true
		}
	}
	return false
}

// Acquire claims an exclusive lease on an AST code entity (or whole file).
// Multiple owners can concurrently hold disjoint entities in the same file.
func (m *EntityLockManager) Acquire(req EntityLockRequest) (EntityLease, error) {
	if m == nil {
		return EntityLease{}, errors.New("corkscrewdb: nil entity lock manager")
	}
	cleanPath := normalizeEntityFilePath(req.FilePath)
	if cleanPath == "" {
		return EntityLease{}, errors.New("corkscrewdb: file_path is required")
	}
	owner := strings.TrimSpace(req.Owner)
	if owner == "" {
		return EntityLease{}, errors.New("corkscrewdb: lock owner is required")
	}
	ttl := req.TTL
	if ttl <= 0 {
		ttl = DefaultEntityLockTTL
	}

	entityKey, kind, lang, startByte, endByte, startLine, endLine, err := resolveRequestedEntity(cleanPath, req)
	if err != nil {
		return EntityLease{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	m.pruneFileExpiredLocked(cleanPath, now)
	m.pruneExpiredLocked(now)

	var renewID string
	for _, id := range m.byFile[cleanPath] {
		held := m.leases[id]
		if held.Owner == owner {
			if renewID == "" && held.Entity == entityKey {
				renewID = id
			}
			continue
		}
		if leasesConflict(entityKey, startByte, endByte, held) {
			return EntityLease{}, &EntityLockConflictError{
				RequestedFile:   cleanPath,
				RequestedEntity: entityKey,
				Holder:          held,
			}
		}
	}
	if renewID != "" {
		held := m.leases[renewID]
		held.Kind = firstNonEmpty(kind, held.Kind)
		held.Language = firstNonEmpty(lang, held.Language)
		if endByte > startByte {
			held.StartByte = startByte
			held.EndByte = endByte
			held.StartLine = startLine
			held.EndLine = endLine
		}
		held.ExpiresAt = now.Add(ttl)
		m.leases[renewID] = held
		return held, nil
	}

	m.seq++
	leaseID := "elock-" + strconv.FormatUint(uint64(now.UnixNano()), 36) + "-" + strconv.FormatUint(m.seq, 36)
	lease := EntityLease{
		LeaseID:    leaseID,
		FilePath:   cleanPath,
		Entity:     entityKey,
		Kind:       kind,
		Language:   lang,
		StartByte:  startByte,
		EndByte:    endByte,
		StartLine:  startLine,
		EndLine:    endLine,
		Owner:      owner,
		AcquiredAt: now,
		ExpiresAt:  now.Add(ttl),
	}
	m.leases[leaseID] = lease
	m.byFile[cleanPath] = append(m.byFile[cleanPath], leaseID)
	return lease, nil
}

// Renew extends an active lease's TTL if held by owner.
func (m *EntityLockManager) Renew(leaseID, owner string, ttl time.Duration) (EntityLease, error) {
	if m == nil {
		return EntityLease{}, errors.New("corkscrewdb: nil entity lock manager")
	}
	leaseID = strings.TrimSpace(leaseID)
	owner = strings.TrimSpace(owner)
	if leaseID == "" || owner == "" {
		return EntityLease{}, errors.New("corkscrewdb: lease_id and owner are required")
	}
	if ttl <= 0 {
		ttl = DefaultEntityLockTTL
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	m.pruneExpiredLocked(now)

	lease, ok := m.leases[leaseID]
	if !ok {
		return EntityLease{}, errors.New("corkscrewdb: entity lease not found or expired")
	}
	if lease.Owner != owner {
		return EntityLease{}, &EntityLockConflictError{
			RequestedFile:   lease.FilePath,
			RequestedEntity: lease.Entity,
			Holder:          lease,
		}
	}
	lease.ExpiresAt = now.Add(ttl)
	m.leases[leaseID] = lease
	return lease, nil
}

// Release frees an active lease held by owner.
func (m *EntityLockManager) Release(leaseID, owner string) error {
	if m == nil {
		return errors.New("corkscrewdb: nil entity lock manager")
	}
	leaseID = strings.TrimSpace(leaseID)
	owner = strings.TrimSpace(owner)
	if leaseID == "" || owner == "" {
		return errors.New("corkscrewdb: lease_id and owner are required")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	m.pruneExpiredLocked(now)

	lease, ok := m.leases[leaseID]
	if !ok {
		return nil
	}
	if lease.Owner != owner {
		return &EntityLockConflictError{
			RequestedFile:   lease.FilePath,
			RequestedEntity: lease.Entity,
			Holder:          lease,
		}
	}
	m.removeLeaseLocked(leaseID)
	return nil
}

// ReleaseOwner frees all active leases held by owner and returns how many were removed.
func (m *EntityLockManager) ReleaseOwner(owner string) int {
	if m == nil {
		return 0
	}
	owner = strings.TrimSpace(owner)
	if owner == "" {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	m.pruneExpiredLocked(now)

	removed := 0
	for id, lease := range m.leases {
		if lease.Owner == owner {
			m.removeLeaseLocked(id)
			removed++
		}
	}
	return removed
}

// List returns active leases (for filePath when non-empty, or across all files).
func (m *EntityLockManager) List(filePath string) []EntityLease {
	if m == nil {
		return nil
	}
	cleanPath := normalizeEntityFilePath(filePath)

	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	m.pruneExpiredLocked(now)

	var out []EntityLease
	if cleanPath != "" {
		for _, id := range m.byFile[cleanPath] {
			if lease, ok := m.leases[id]; ok {
				out = append(out, lease)
			}
		}
	} else {
		out = make([]EntityLease, 0, len(m.leases))
		for _, lease := range m.leases {
			out = append(out, lease)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].FilePath != out[j].FilePath {
			return out[i].FilePath < out[j].FilePath
		}
		if out[i].StartByte != out[j].StartByte {
			return out[i].StartByte < out[j].StartByte
		}
		if out[i].Entity != out[j].Entity {
			return out[i].Entity < out[j].Entity
		}
		return out[i].LeaseID < out[j].LeaseID
	})
	return out
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
