package omni

import (
	"bufio"
	"bytes"
	"cmp"
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"iter"
	"math"
	"runtime"
	"slices"
	"sync"
)

// Index stores Q4 vectors or Q3 vectors and term hashes. The caller owns the
// backing ReaderAt and must keep it open and unchanged throughout use.
type Index struct {
	model  *Model
	src    io.ReaderAt
	count  int64
	hybrid bool
}

// Hit refers to the zero-based input row. The score is cosine similarity.
type Hit struct {
	Row   int64   `json:"row"`
	Score float64 `json:"score"`
}

// A scale cancels out in cosine. Clip at three RMS to preserve resolution
// in the presence of an outlier.
func clipScale(x []float32, limit float64) float64 {
	var peak, sum float64
	for _, a := range x {
		v := float64(a)
		peak = max(peak, math.Abs(v))
		sum += v * v
	}
	return min(peak, 3*math.Sqrt(sum/float64(len(x)))) / limit
}

// The first coordinate uses the low nibble.
func quantize4(dst []byte, x []float32) {
	scale := clipScale(x, 7)
	if scale == 0 {
		clear(dst)
		return
	}

	code := func(v float32) byte {
		level := math.RoundToEven(float64(v) / scale)
		return byte(int8(min(7, max(-7, level)))) & 15
	}
	for i := range dst {
		dst[i] = code(x[2*i]) | code(x[2*i+1])<<4
	}
}

// Keep the two signed coordinates and their squared norm together. The
// table fits in L1 and is independent of both the query and model width.
var nibblePairs = func() (table [256]struct {
	lo, hi float64
	norm   int
}) {
	for i := range table {
		a, b := int(int8(i<<4)>>4), int(int8(i)>>4)
		table[i].lo, table[i].hi = float64(a), float64(b)
		table[i].norm = a*a + b*b
	}
	return
}()

// score4f is score4 with the query pre-converted to float64 once outside
// the row loop. float64(float32) conversion is exact, so results match.
func score4f(q []float64, row []byte) float64 {
	var dot float64
	var norm int
	for i, v := range row {
		p := &nibblePairs[v]
		dot += q[2*i]*p.lo + q[2*i+1]*p.hi
		norm += p.norm
	}
	if norm == 0 {
		return 0
	}
	return max(-1, min(1, dot/math.Sqrt(float64(norm))))
}

// Embeddings from Model.Embed are already normalized.
func score4(q []float32, row []byte) float64 {
	var dot float64
	var norm int
	for i, v := range row {
		p := &nibblePairs[v]
		dot += float64(q[2*i])*p.lo + float64(q[2*i+1])*p.hi
		norm += p.norm
	}
	if norm == 0 {
		return 0
	}
	return max(-1, min(1, dot/math.Sqrt(float64(norm))))
}

const indexHeaderSize = 12 + sha256.Size

func (m *Model) indexHeader(hybrid bool) []byte {
	h := make([]byte, indexHeaderSize)
	if hybrid {
		copy(h, hybridMagic)
	} else {
		copy(h, "EOSOQ4v1")
	}
	binary.LittleEndian.PutUint32(h[8:], uint32(m.width))
	copy(h[12:], m.fingerprint[:])
	return h
}

// WriteIndex embeds documents in order and returns the number of rows.
// Only vectors are stored. Discard partial output on error.
func (m *Model) WriteIndex(w io.Writer, docs iter.Seq2[string, error]) (int64, error) {
	return m.writeIndex(w, docs, false, nil, nil)
}

// WriteHybridIndex stores 192 vector bytes and 32 two-byte fingerprints.
// Fingerprints are lossy word identifiers and should be protected like source data.
func (m *Model) WriteHybridIndex(w io.Writer, docs iter.Seq2[string, error]) (int64, error) {
	if !m.supportsHybrid() {
		return 0, fmt.Errorf("hybrid indexing requires a Focus-family model")
	}
	return m.writeIndex(w, docs, true, nil, nil)
}

// RewriteHybrid writes a fresh index. For each new ordinal in reuse, copy
// the mapped old row in place of embedding its input. The caller must verify
// identical source content and keep the old index intact.
func (idx *Index) RewriteHybrid(w io.Writer, docs iter.Seq2[string, error], reuse map[int64]int64) (int64, error) {
	if idx == nil || !idx.hybrid {
		return 0, fmt.Errorf("expected a hybrid source index")
	}
	return idx.model.writeIndex(w, docs, true, idx, reuse)
}

func (m *Model) writeIndex(w io.Writer, docs iter.Seq2[string, error], hybrid bool, prior *Index, reuse map[int64]int64) (int64, error) {
	if m == nil || m.width == 0 || w == nil || docs == nil {
		return 0, fmt.Errorf("invalid index inputs")
	}
	dst := bufio.NewWriterSize(w, 64<<10)
	sum := sha256.New()
	checked := io.MultiWriter(dst, sum)
	if _, err := checked.Write(m.indexHeader(hybrid)); err != nil {
		return 0, err
	}
	rowBytes := m.width / 2

	// Rows are embedded in parallel batches but written strictly in input
	// order, so the output is byte-identical to the sequential path. Each
	// batch slot owns its own row buffer; the model is read-only here.
	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	batchSize := 4 * workers
	if batchSize < 8 {
		batchSize = 8
	}
	texts := make([]string, 0, batchSize)
	rows := make([][]byte, batchSize)
	for i := range rows {
		rows[i] = make([]byte, rowBytes)
	}
	var count int64

	flush := func() error {
		if len(texts) == 0 {
			return nil
		}
		var wg sync.WaitGroup
		// Reuse-mapped rows read from prior and are done serially to keep
		// ReadAt access ordered and avoid concurrent use of prior.src.
		sem := make(chan struct{}, workers)
		for i, text := range texts {
			ordinal := count + int64(i)
			if _, ok := reuse[ordinal]; ok {
				continue
			}
			wg.Add(1)
			sem <- struct{}{}
			go func(i int, text string) {
				defer func() { <-sem; wg.Done() }()
				if hybrid {
					m.hybridRow(rows[i], text)
				} else {
					quantize4(rows[i], m.Embed(text))
				}
			}(i, text)
		}
		wg.Wait()
		for i := range texts {
			ordinal := count + int64(i)
			if from, ok := reuse[ordinal]; ok {
				if from < 0 || from >= prior.count {
					return fmt.Errorf("invalid source row %d", from)
				}
				if _, err := prior.src.ReadAt(rows[i], indexHeaderSize+from*int64(rowBytes)); err != nil {
					return err
				}
			}
			if _, err := checked.Write(rows[i]); err != nil {
				return err
			}
		}
		count += int64(len(texts))
		texts = texts[:0]
		return nil
	}

	for text, err := range docs {
		if err != nil {
			if ferr := flush(); ferr != nil {
				return count, ferr
			}
			return count, err
		}
		texts = append(texts, text)
		if len(texts) == batchSize {
			if err := flush(); err != nil {
				return count, err
			}
		}
	}
	if err := flush(); err != nil {
		return count, err
	}
	if _, err := dst.Write(sum.Sum(nil)); err != nil {
		return count, err
	}
	return count, dst.Flush()
}

// OpenIndex verifies the model identity, layout and checksum in bounded memory.
func (m *Model) OpenIndex(r io.ReaderAt, size int64) (*Index, error) {
	n := size - indexHeaderSize - sha256.Size
	if m == nil || m.width == 0 || r == nil || size < indexHeaderSize+sha256.Size || n%int64(m.width/2) != 0 {
		return nil, fmt.Errorf("invalid Omni index size or model")
	}
	src := io.NewSectionReader(r, 0, size)
	var header [indexHeaderSize]byte
	if _, err := io.ReadFull(src, header[:]); err != nil {
		return nil, err
	}
	hybrid := string(header[:8]) == hybridMagic
	if (hybrid && !m.supportsHybrid()) || !bytes.Equal(header[:], m.indexHeader(hybrid)) {
		return nil, fmt.Errorf("index format or model mismatch")
	}
	sum := sha256.New()
	sum.Write(header[:])
	block := make([]byte, 64<<10)
	for left := n; left > 0; {
		b := block[:min(int64(len(block)), left)]
		if _, err := io.ReadFull(src, b); err != nil {
			return nil, err
		}
		if hybrid {
			for off := 0; off < len(b); off += 256 {
				if !validHybrid(b[off:][:256]) {
					return nil, fmt.Errorf("invalid hybrid row")
				}
			}
		} else {
			for _, v := range b {
				if v&15 == 8 || v>>4 == 8 {
					return nil, fmt.Errorf("invalid signed Q4 row")
				}
			}
		}
		sum.Write(b)
		left -= int64(len(b))
	}
	var footer [sha256.Size]byte
	if _, err := io.ReadFull(src, footer[:]); err != nil {
		return nil, err
	}
	if !bytes.Equal(sum.Sum(nil), footer[:]) {
		return nil, fmt.Errorf("index checksum mismatch")
	}
	return &Index{model: m, src: r, count: n / int64(m.width/2), hybrid: hybrid}, nil
}

// A min-heap retains the worst accepted hit at the root.
type hits []Hit

func (h hits) Len() int           { return len(h) }
func (h hits) Less(i, j int) bool { return rankHit(h[i], h[j]) > 0 }
func (h hits) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *hits) Push(v any)        { *h = append(*h, v.(Hit)) }
func (h *hits) Pop() any          { a := *h; *h = a[:len(a)-1]; return a[len(a)-1] }

// shortHit embeds the hybrid term tags directly in the heap entry, avoiding
// a per-shortlist-entry map.
type shortHit struct {
	Hit
	tags [64]byte
}

type shortHits []shortHit

func (h shortHits) Len() int           { return len(h) }
func (h shortHits) Less(i, j int) bool { return rankHit(h[i].Hit, h[j].Hit) > 0 }
func (h shortHits) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *shortHits) Push(v any)        { *h = append(*h, v.(shortHit)) }
func (h *shortHits) Pop() any          { a := *h; *h = a[:len(a)-1]; return a[len(a)-1] }

func rankHit(a, b Hit) int {
	if c := cmp.Compare(b.Score, a.Score); c != 0 {
		return c
	}
	return cmp.Compare(a.Row, b.Row)
}

// Search scans packed document vectors against a full precision query. Ties
// favor earlier rows. Hybrid scores add up to 0.20 to the cosine for matching
// words in the top 100, so the returned scores can exceed one.
func (idx *Index) Search(text string, k int) ([]Hit, error) {
	if idx == nil || idx.model == nil || k <= 0 {
		return nil, fmt.Errorf("invalid index or top count")
	}
	var q []float32
	var terms []term
	limit := k
	hybrid := idx.hybrid
	if hybrid {
		if k > shortlist {
			return nil, fmt.Errorf("hybrid search supports at most %d hits", shortlist)
		}
		q, terms = idx.model.hybridEmbedding(text)
		limit = shortlist
	} else {
		q = idx.model.Embed(text)
	}
	// Pre-convert the query once; per-row scoring reuses these exact values.
	q64 := make([]float64, len(q))
	for i, v := range q {
		q64[i] = float64(v)
	}
	width := len(q) / 2
	workers := 1
	if idx.count >= 2048 {
		workers = min(runtime.GOMAXPROCS(0), int(idx.count))
		if workers < 1 {
			workers = 1
		}
	}
	results := make([]shortHits, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	chunk := int64(1)
	if workers > 0 {
		chunk = (idx.count + int64(workers) - 1) / int64(workers)
		if chunk < 1 {
			chunk = 1
		}
	}
	for w := 0; w < workers; w++ {
		start := int64(w) * chunk
		end := min(idx.count, start+chunk)
		if start >= end {
			results[w] = nil
			continue
		}
		wg.Add(1)
		go func(w int, start, end int64) {
			defer wg.Done()
			src := bufio.NewReaderSize(io.NewSectionReader(idx.src, indexHeaderSize+start*int64(width), (end-start)*int64(width)), 64<<10)
			best := make(shortHits, 0, min(int64(limit), end-start, 1024))
			row := make([]byte, width)
			for i := start; i < end; i++ {
				if _, err := io.ReadFull(src, row); err != nil {
					errs[w] = err
					return
				}
				var sc float64
				if hybrid {
					sc = score3f(q64, row)
				} else {
					sc = score4f(q64, row)
				}
				h := shortHit{Hit: Hit{Row: i, Score: sc}}
				if len(best) == limit && rankHit(h.Hit, best[0].Hit) >= 0 {
					continue
				}
				if hybrid {
					copy(h.tags[:], row[vectorBytes:])
				}
				if len(best) < limit {
					best = append(best, h)
					if len(best) == limit {
						heap.Init(&best)
					}
				} else {
					best[0] = h
					heap.Fix(&best, 0)
				}
			}
			results[w] = best
		}(w, start, end)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	// Deterministic merge: the top-limit set under the total rankHit order
	// does not depend on insertion order.
	best := make(shortHits, 0, min(int64(limit), idx.count, 1024))
	for _, part := range results {
		for _, h := range part {
			if len(best) == limit && rankHit(h.Hit, best[0].Hit) >= 0 {
				continue
			}
			if len(best) < limit {
				best = append(best, h)
				if len(best) == limit {
					heap.Init(&best)
				}
			} else {
				best[0] = h
				heap.Fix(&best, 0)
			}
		}
	}
	if hybrid {
		for i := range best {
			best[i].Score += bonus * overlap(terms, best[i].tags[:])
		}
	}
	slices.SortFunc(best, func(a, b shortHit) int { return rankHit(a.Hit, b.Hit) })
	out := make([]Hit, min(k, len(best)))
	for i := range out {
		out[i] = best[i].Hit
	}
	return out, nil
}
