package corkscrewdb

import (
	"bytes"
	"container/heap"
	"container/list"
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
	"lukechampine.com/blake3"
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
	starts := make([]uint32, 1, bytes.Count(src, entityLineBreak)+1)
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

var entityLineBreak = []byte{'\n'}

// cachedEntityParser holds per-language gotreesitter state reused across
// extractions: a ParserPool (parsing), the compiled TagsQuery, and — for
// languages whose external scanner needs a TokenSourceFactory — a sync.Pool
// of Tagger instances (a single Tagger is not goroutine-safe because it
// reuses its matches buffer, so taggers are checked out exclusively).
type cachedEntityParser struct {
	pool         *gotreesitter.ParserPool
	query        *gotreesitter.Query // compiled TagsQuery; nil if none/uncompilable
	taggerPool   sync.Pool           // *gotreesitter.Tagger; only when tokenFactory != nil
	tokenFactory gotreesitter.TokenSourceFactory
	entryName    string
}

// astCacheMax bounds the content-hash AST extraction cache.
const astCacheMax = 256
const astCacheMaxBytes = 16 << 20

type astCacheEntry struct {
	key      [32]byte
	entities []CodeEntity
	size     int
}

var astCache = struct {
	sync.Mutex
	ll    *list.List
	items map[[32]byte]*list.Element
	bytes int
}{ll: list.New(), items: make(map[[32]byte]*list.Element)}

func astCacheKey(filePath string, src []byte) [32]byte {
	h := blake3.New(32, nil)
	h.Write([]byte(filePath))
	h.Write([]byte{0})
	h.Write(src)
	var k [32]byte
	h.Sum(k[:0])
	return k
}

func astCacheGet(k [32]byte) ([]CodeEntity, bool) {
	astCache.Lock()
	defer astCache.Unlock()
	el, ok := astCache.items[k]
	if !ok {
		return nil, false
	}
	astCache.ll.MoveToFront(el)
	return el.Value.(*astCacheEntry).entities, true
}

func astCachePut(k [32]byte, ents []CodeEntity) {
	astCache.Lock()
	defer astCache.Unlock()
	size := len(ents) * 128
	for _, ent := range ents {
		size += len(ent.Key) + len(ent.Kind) + len(ent.Name) + len(ent.QualifiedName) + len(ent.NodeType) + len(ent.Language) + len(ent.FilePath) + len(ent.Source)
	}
	if size > astCacheMaxBytes/4 {
		return
	}
	if el, ok := astCache.items[k]; ok {
		astCache.bytes -= el.Value.(*astCacheEntry).size
		astCache.ll.Remove(el)
		delete(astCache.items, k)
	}
	el := astCache.ll.PushFront(&astCacheEntry{key: k, entities: ents, size: size})
	astCache.items[k] = el
	astCache.bytes += size
	for astCache.ll.Len() > astCacheMax || astCache.bytes > astCacheMaxBytes {
		back := astCache.ll.Back()
		entry := back.Value.(*astCacheEntry)
		astCache.bytes -= entry.size
		astCache.ll.Remove(back)
		delete(astCache.items, entry.key)
	}
}

var entityParsers sync.Map // map[string]*cachedEntityParser, keyed by entry.Name

func cachedParserFor(entry *grammars.LangEntry, fallbackKey string) *cachedEntityParser {
	key := entry.Name
	if key == "" {
		key = fallbackKey
	}
	if v, ok := entityParsers.Load(key); ok {
		return v.(*cachedEntityParser)
	}
	lang := entry.Language()
	cp := &cachedEntityParser{
		pool:      gotreesitter.NewParserPool(lang),
		entryName: entry.Name,
	}
	if entry.TokenSourceFactory != nil {
		cp.tokenFactory = func(source []byte) (gotreesitter.TokenSource, error) {
			return entry.TokenSourceFactory(source, lang), nil
		}
		cp.taggerPool.New = func() any {
			var opts []gotreesitter.TaggerOption
			if cp.tokenFactory != nil {
				opts = append(opts, gotreesitter.WithTaggerTokenSourceFactory(func(source []byte) gotreesitter.TokenSource {
					ts, _ := cp.tokenFactory(source)
					return ts
				}))
			}
			tg, tgErr := gotreesitter.NewTagger(lang, entry.TagsQuery, opts...)
			if tgErr != nil {
				return nil
			}
			return tg
		}
	} else if entry.TagsQuery != "" {
		if q, qErr := gotreesitter.NewQuery(entry.TagsQuery, lang); qErr == nil {
			cp.query = q
		}
	}
	actual, _ := entityParsers.LoadOrStore(key, cp)
	return actual.(*cachedEntityParser)
}

// sourceLineCount returns the number of lines in src using a single
// bytes.Count scan (no line-start table allocation).
func sourceLineCount(src []byte) uint32 {
	if len(src) == 0 {
		return 0
	}
	n := bytes.Count(src, entityLineBreak)
	if src[len(src)-1] != '\n' {
		n++
	}
	return uint32(n)
}

// lineAtByte returns the 1-based line containing byte offset in src.
func lineAtByte(src []byte, offset uint32) uint32 {
	if offset > uint32(len(src)) {
		offset = uint32(len(src))
	}
	return uint32(bytes.Count(src[:offset], entityLineBreak)) + 1
}

// ExtractCodeEntities parses src using gotreesitter (language auto-detected from
// filePath) and extracts language-neutral AST definition entities with stable
// keys, qualified names, byte spans, and 1-based line numbers.
func ExtractCodeEntities(filePath string, src []byte) ([]CodeEntity, error) {
	return extractCodeEntities(filePath, src, true)
}

func extractCodeEntities(filePath string, src []byte, includeSource bool) ([]CodeEntity, error) {
	cleanPath := normalizeEntityFilePath(filePath)
	if cleanPath == "" || len(src) == 0 {
		return nil, nil
	}
	entry := grammars.DetectLanguage(cleanPath)
	if entry == nil {
		return nil, nil
	}
	key := astCacheKey(cleanPath, src)
	if cached, ok := astCacheGet(key); ok {
		return cloneEntities(cached, includeSource), nil
	}
	ents, err := extractCodeEntitiesUncached(cleanPath, entry, src, true)
	if err != nil {
		return nil, err
	}
	astCachePut(key, ents)
	return cloneEntities(ents, includeSource), nil
}

// cloneEntities returns a copy so cached slices are never shared with callers.
// When includeSource is false the Source field is blanked.
func cloneEntities(in []CodeEntity, includeSource bool) []CodeEntity {
	if in == nil {
		return nil
	}
	out := make([]CodeEntity, len(in))
	copy(out, in)
	if !includeSource {
		for i := range out {
			out[i].Source = ""
		}
	}
	return out
}

func extractCodeEntitiesUncached(cleanPath string, entry *grammars.LangEntry, src []byte, includeSource bool) ([]CodeEntity, error) {
	cp := cachedParserFor(entry, cleanPath)
	var tree *gotreesitter.Tree
	var err error
	if cp.tokenFactory != nil {
		tree, err = cp.pool.ParseWithTokenSourceFactory(src, cp.tokenFactory)
	} else {
		tree, err = cp.pool.Parse(src)
	}
	if tree != nil {
		defer tree.Release()
	}
	if err != nil {
		return nil, err
	}

	spans := gotreesitter.ExtractDefinitionSpans(tree)
	if len(spans) == 0 && entry.TagsQuery != "" {
		if cp.tokenFactory != nil {
			if tg, _ := cp.taggerPool.Get().(*gotreesitter.Tagger); tg != nil {
				for _, tag := range tg.TagTree(tree) {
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
				cp.taggerPool.Put(tg)
			}
		} else if cp.query != nil {
			for _, match := range cp.query.Execute(tree) {
				var defNode, nameNode *gotreesitter.Node
				var kind string
				for i := range match.Captures {
					captr := &match.Captures[i]
					if captr.Node == nil {
						continue
					}
					if strings.HasPrefix(captr.Name, "definition.") {
						if defNode == nil {
							defNode = captr.Node
							kind = strings.TrimPrefix(captr.Name, "definition.")
						}
					} else if captr.Name == "name" && nameNode == nil {
						nameNode = captr.Node
					}
				}
				if defNode == nil {
					continue
				}
				sp := gotreesitter.DefinitionSpan{
					Lang:          entry.Name,
					Kind:          kind,
					StartByte:     defNode.StartByte(),
					EndByte:       defNode.EndByte(),
					NameStartByte: defNode.StartByte(),
					NameEndByte:   defNode.EndByte(),
				}
				if nameNode != nil {
					sp.NameStartByte = nameNode.StartByte()
					sp.NameEndByte = nameNode.EndByte()
					if int(sp.NameStartByte) <= len(src) && int(sp.NameEndByte) <= len(src) && sp.NameEndByte >= sp.NameStartByte {
						sp.Name = string(src[sp.NameStartByte:sp.NameEndByte])
					}
				}
				spans = append(spans, sp)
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
			name = "anon_B" + strconv.Itoa(int(start))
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
			key = baseKey + "@L" + strconv.Itoa(int(startLine))
			if keyCounts[key] > 0 {
				key = baseKey + "@B" + strconv.Itoa(int(start))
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
		}
		if includeSource {
			ce.Source = string(src[start:end])
		}
		entities = append(entities, ce)
		stack = append(stack, ce)
	}
	return entities, nil
}

// ResolveCodeEntityAtOffset resolves the tightest AST definition entity
// enclosing byteOffset in filePath/src.
func ResolveCodeEntityAtOffset(filePath string, src []byte, byteOffset uint32) (CodeEntity, bool, error) {
	entities, err := extractCodeEntities(filePath, src, false)
	if err != nil || len(entities) == 0 {
		return CodeEntity{}, false, err
	}
	bestIdx := -1
	var bestSpan uint32
	for i := range entities {
		ent := &entities[i]
		if ent.StartByte <= byteOffset && byteOffset < ent.EndByte {
			span := ent.EndByte - ent.StartByte
			if bestIdx < 0 || span <= bestSpan {
				bestIdx = i
				bestSpan = span
			}
		}
	}
	if bestIdx < 0 {
		return CodeEntity{}, false, nil
	}
	best := entities[bestIdx]
	// Only the winning entity pays for a Source copy.
	best.Source = string(src[best.StartByte:best.EndByte])
	return best, true, nil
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
	LeaseID   string `json:"lease_id"`
	FilePath  string `json:"file_path"`
	Entity    string `json:"entity"`
	Kind      string `json:"kind,omitempty"`
	Language  string `json:"language,omitempty"`
	StartByte uint32 `json:"start_byte,omitempty"`
	EndByte   uint32 `json:"end_byte,omitempty"`
	StartLine uint32 `json:"start_line,omitempty"`
	EndLine   uint32 `json:"end_line,omitempty"`
	Owner     string `json:"owner"`
	// FenceToken is a monotonic, manager-wide fencing token assigned at
	// acquisition. Later grants always carry a strictly larger token.
	FenceToken uint64    `json:"fence_token"`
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
	mu         sync.Mutex
	leases     map[string]EntityLease // leaseID -> lease
	byFile     map[string][]string    // filePath -> active leaseIDs
	byOwner    map[string][]string    // owner -> active leaseIDs
	byFilePos  map[string]int         // leaseID -> index in byFile[filePath]
	byOwnerPos map[string]int         // leaseID -> index in byOwner[owner]
	expiry     leaseExpiryHeap        // min-heap by ExpiresAt (+ leaseID->index)
	seq        uint64
	fence      uint64 // last issued FenceToken; guarded by mu
	lastSweep  time.Time
	nowFn      func() time.Time
}

// leaseExpiryItem is one entry in the expiry min-heap.
type leaseExpiryItem struct {
	leaseID   string
	expiresAt time.Time
}

// leaseExpiryHeap is a min-heap of lease expiries ordered by (expiresAt,
// leaseID). The index map keeps Renew/Release/prune at O(log n) worst-case
// (heap fix/remove) instead of scanning every lease.
type leaseExpiryHeap struct {
	items []leaseExpiryItem
	index map[string]int // leaseID -> position in items
}

func (h *leaseExpiryHeap) Len() int { return len(h.items) }

func (h *leaseExpiryHeap) Less(i, j int) bool {
	if !h.items[i].expiresAt.Equal(h.items[j].expiresAt) {
		return h.items[i].expiresAt.Before(h.items[j].expiresAt)
	}
	return h.items[i].leaseID < h.items[j].leaseID
}

func (h *leaseExpiryHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	if h.index != nil {
		h.index[h.items[i].leaseID] = i
		h.index[h.items[j].leaseID] = j
	}
}

func (h *leaseExpiryHeap) Push(x any) {
	item := x.(leaseExpiryItem)
	if h.index == nil {
		h.index = make(map[string]int)
	}
	h.index[item.leaseID] = len(h.items)
	h.items = append(h.items, item)
}

func (h *leaseExpiryHeap) Pop() any {
	old := h.items
	n := len(old)
	item := old[n-1]
	h.items = old[:n-1]
	delete(h.index, item.leaseID)
	return item
}

// NewEntityLockManager constructs a standalone concurrency-safe EntityLockManager.
// NewEntityLockManager constructs a standalone concurrency-safe EntityLockManager.
func NewEntityLockManager() *EntityLockManager {
	return &EntityLockManager{
		leases:     make(map[string]EntityLease),
		byFile:     make(map[string][]string),
		byOwner:    make(map[string][]string),
		byFilePos:  make(map[string]int),
		byOwnerPos: make(map[string]int),
		expiry:     leaseExpiryHeap{index: make(map[string]int)},
		nowFn:      time.Now,
	}
}

func (m *EntityLockManager) ensureInitLocked() {
	if m.leases == nil {
		m.leases = make(map[string]EntityLease)
	}
	if m.byFile == nil {
		m.byFile = make(map[string][]string)
	}
	if m.byOwner == nil {
		m.byOwner = make(map[string][]string)
	}
	if m.byFilePos == nil {
		m.byFilePos = make(map[string]int)
	}
	if m.byOwnerPos == nil {
		m.byOwnerPos = make(map[string]int)
	}
	if m.expiry.index == nil {
		m.expiry.index = make(map[string]int)
	}
}

// pushExpiryLocked inserts or updates (heap.Fix) a lease's expiry entry.
func (m *EntityLockManager) pushExpiryLocked(leaseID string, expiresAt time.Time) {
	if idx, ok := m.expiry.index[leaseID]; ok {
		m.expiry.items[idx].expiresAt = expiresAt
		heap.Fix(&m.expiry, idx)
		return
	}
	heap.Push(&m.expiry, leaseExpiryItem{leaseID: leaseID, expiresAt: expiresAt})
}

func (m *EntityLockManager) removeExpiryLocked(leaseID string) {
	if idx, ok := m.expiry.index[leaseID]; ok {
		heap.Remove(&m.expiry, idx)
	}
}

func appendLeaseID(ids []string, pos map[string]int, leaseID string) []string {
	pos[leaseID] = len(ids)
	return append(ids, leaseID)
}

// removeLeaseID swap-removes leaseID from ids in O(1) via the position index
// (falling back to a linear scan if the index is stale, e.g. a zero-value
// manager with pre-populated slices).
func removeLeaseID(ids []string, pos map[string]int, leaseID string) []string {
	idx, ok := pos[leaseID]
	if !ok || idx < 0 || idx >= len(ids) || ids[idx] != leaseID {
		idx = -1
		for i, existingID := range ids {
			if existingID == leaseID {
				idx = i
				break
			}
		}
		if idx < 0 {
			delete(pos, leaseID)
			return ids
		}
	}
	last := ids[len(ids)-1]
	ids[idx] = last
	if last != leaseID {
		pos[last] = idx
	}
	ids = ids[:len(ids)-1]
	delete(pos, leaseID)
	return ids
}

func (m *EntityLockManager) now() time.Time {
	if m.nowFn != nil {
		return m.nowFn().UTC()
	}
	return time.Now().UTC()
}

// rebuildExpiryLocked reconstructs the heap from the leases map. It runs
// only if the heap/leases sizes disagree (e.g. a zero-value manager whose
// leases were populated without going through Acquire).
func (m *EntityLockManager) rebuildExpiryLocked() {
	items := make([]leaseExpiryItem, 0, len(m.leases))
	for id, lease := range m.leases {
		items = append(items, leaseExpiryItem{leaseID: id, expiresAt: lease.ExpiresAt})
	}
	m.expiry.items = items
	m.expiry.index = make(map[string]int, len(items))
	for i, item := range items {
		m.expiry.index[item.leaseID] = i
	}
	heap.Init(&m.expiry)
}

func (m *EntityLockManager) pruneExpiredLocked(now time.Time) {
	m.ensureInitLocked()
	if len(m.expiry.items) != len(m.leases) {
		m.rebuildExpiryLocked()
	}
	for m.expiry.Len() > 0 {
		top := m.expiry.items[0]
		if top.expiresAt.After(now) {
			break
		}
		heap.Pop(&m.expiry)
		lease, ok := m.leases[top.leaseID]
		if !ok {
			continue
		}
		if lease.ExpiresAt.After(now) {
			// Stale heap entry (expiry was extended): reinsert at its live expiry.
			heap.Push(&m.expiry, leaseExpiryItem{leaseID: top.leaseID, expiresAt: lease.ExpiresAt})
			continue
		}
		m.removeLeaseLocked(top.leaseID)
	}
	m.lastSweep = now
}

func (m *EntityLockManager) pruneFileExpiredLocked(filePath string, now time.Time) {
	// The global expiry heap makes per-file pruning unnecessary (and cheaper):
	// expired leases are popped from the heap top regardless of file.
	m.pruneExpiredLocked(now)
}

func (m *EntityLockManager) removeLeaseLocked(leaseID string) {
	lease, ok := m.leases[leaseID]
	if !ok {
		return
	}
	delete(m.leases, leaseID)
	m.removeExpiryLocked(leaseID)
	if ids, ok := m.byFile[lease.FilePath]; ok {
		ids = removeLeaseID(ids, m.byFilePos, leaseID)
		if len(ids) == 0 {
			delete(m.byFile, lease.FilePath)
		} else {
			m.byFile[lease.FilePath] = ids
		}
	}
	if ids, ok := m.byOwner[lease.Owner]; ok {
		ids = removeLeaseID(ids, m.byOwnerPos, leaseID)
		if len(ids) == 0 {
			delete(m.byOwner, lease.Owner)
		} else {
			m.byOwner[lease.Owner] = ids
		}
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

	// Whole-file locks ("*" or "" with no byte span) never need a parse:
	// short-circuit before ExtractCodeEntities and count lines with a
	// single bytes.Count scan instead of building a line-start table.
	if len(req.Source) > 0 && (entity == "*" || (entity == "" && endByte == startByte)) {
		return "*", "file", "", 0, uint32(len(req.Source)), 1, sourceLineCount(req.Source), nil
	}

	hasGrammar := false
	if len(req.Source) > 0 {
		hasGrammar = grammars.DetectLanguage(cleanPath) != nil
		entities, parseErr := extractCodeEntities(cleanPath, req.Source, false)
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
			endOff := endByte
			if endOff > startByte {
				endOff--
			}
			return "span:" + strconv.Itoa(int(startByte)) + "-" + strconv.Itoa(int(endByte)), "span", "", startByte, endByte,
				lineAtByte(req.Source, startByte), lineAtByte(req.Source, endOff), nil
		}
		if entity != "" && entity != "*" && (len(entities) > 0 || hasGrammar) {
			if matched, ok, matchErr := matchCodeEntity(entities, entity); matchErr != nil {
				return "", "", "", 0, 0, 0, 0, matchErr
			} else if ok {
				return matched.Key, matched.Kind, matched.Language, matched.StartByte, matched.EndByte, matched.StartLine, matched.EndLine, nil
			}
			return "", "", "", 0, 0, 0, 0, fmt.Errorf("corkscrewdb: entity %q not found in %s", entity, cleanPath)
		}
	}

	if entity == "" {
		if endByte > startByte {
			entity = "span:" + strconv.Itoa(int(startByte)) + "-" + strconv.Itoa(int(endByte))
			kind = "span"
		} else {
			entity = "*"
			kind = "file"
		}
	}
	return entity, kind, lang, startByte, endByte, startLine, endLine, nil
}

func matchCodeEntity(entities []CodeEntity, target string) (CodeEntity, bool, error) {
	// Single pass over entities, preserving the original precedence:
	// exact Key > QualifiedName > Name. Ambiguity key lists are allocated
	// lazily only when a second match in the same bucket is seen.
	qualIdx, qualCount := -1, 0
	var qualKeys []string
	nameIdx, nameCount := -1, 0
	var nameKeys []string
	for i := range entities {
		ent := &entities[i]
		if ent.Key == target {
			return *ent, true, nil
		}
		if ent.QualifiedName == target {
			qualCount++
			switch qualCount {
			case 1:
				qualIdx = i
			case 2:
				qualKeys = []string{entities[qualIdx].Key, ent.Key}
			default:
				qualKeys = append(qualKeys, ent.Key)
			}
		}
		if ent.Name == target {
			nameCount++
			switch nameCount {
			case 1:
				nameIdx = i
			case 2:
				nameKeys = []string{entities[nameIdx].Key, ent.Key}
			default:
				nameKeys = append(nameKeys, ent.Key)
			}
		}
	}
	if qualCount == 1 {
		return entities[qualIdx], true, nil
	}
	if qualCount > 1 {
		return CodeEntity{}, false, fmt.Errorf("corkscrewdb: ambiguous entity %q (candidates: %s)", target, strings.Join(qualKeys, ", "))
	}
	if nameCount == 1 {
		return entities[nameIdx], true, nil
	}
	if nameCount > 1 {
		return CodeEntity{}, false, fmt.Errorf("corkscrewdb: ambiguous entity %q (candidates: %s)", target, strings.Join(nameKeys, ", "))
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
		return reqStart < held.EndByte && held.StartByte < reqEnd
	}
	// If either side locked by logical entity name without Source/byte spans,
	// conflict when normalized qualified/base names refer to the same symbol.
	// Zero-alloc: substring comparisons only, no "."+name concatenation.
	if reqEntity != "" && held.Entity != "" && !isSpanEntity(reqEntity) && !isSpanEntity(held.Entity) {
		reqBase := entityBaseName(reqEntity)
		heldBase := entityBaseName(held.Entity)
		if reqBase == heldBase || hasDotSuffix(heldBase, reqBase) || hasDotSuffix(reqBase, heldBase) {
			return true
		}
	}
	return false
}

func isSpanEntity(entity string) bool {
	return len(entity) >= len("span:") && entity[:len("span:")] == "span:"
}

// hasDotSuffix reports strings.HasSuffix(s, "."+suffix) without allocating
// the concatenated suffix.
func hasDotSuffix(s, suffix string) bool {
	return len(s) > len(suffix) && s[len(s)-len(suffix)-1] == '.' && s[len(s)-len(suffix):] == suffix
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
	m.ensureInitLocked()

	now := m.now()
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
		m.pushExpiryLocked(renewID, held.ExpiresAt)
		return held, nil
	}

	m.seq++
	leaseID := "elock-" + strconv.FormatUint(uint64(now.UnixNano()), 36) + "-" + strconv.FormatUint(m.seq, 36)
	m.fence++
	lease := EntityLease{
		LeaseID:    leaseID,
		FenceToken: m.fence,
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
	m.byFile[cleanPath] = appendLeaseID(m.byFile[cleanPath], m.byFilePos, leaseID)
	m.byOwner[owner] = appendLeaseID(m.byOwner[owner], m.byOwnerPos, leaseID)
	m.pushExpiryLocked(leaseID, lease.ExpiresAt)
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
	m.ensureInitLocked()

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
	m.pushExpiryLocked(leaseID, lease.ExpiresAt)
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
	m.ensureInitLocked()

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
	m.ensureInitLocked()

	now := m.now()
	m.pruneExpiredLocked(now)

	ids := append([]string(nil), m.byOwner[owner]...)
	removed := 0
	for _, id := range ids {
		if lease, ok := m.leases[id]; ok && lease.Owner == owner {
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
	m.ensureInitLocked()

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
	m.mu.Unlock()
	// Sort outside the lock: the snapshot is already copied by value.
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
