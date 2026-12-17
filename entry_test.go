package corkscrewdb

import "testing"

func TestEntryTextSet(t *testing.T) {
	e := Entry{
		Text:     "hello world",
		Metadata: map[string]string{"source": "test"},
	}
	if e.Text != "hello world" {
		t.Fatalf("Text = %q, want %q", e.Text, "hello world")
	}
	if e.Metadata["source"] != "test" {
		t.Fatalf("Metadata[source] = %q, want %q", e.Metadata["source"], "test")
	}
}

func TestSearchResultOrdering(t *testing.T) {
	results := []SearchResult{
		{ID: "a", Score: 0.9},
		{ID: "b", Score: 0.5},
		{ID: "c", Score: 0.7},
	}
	sortSearchResults(results)
	if results[0].ID != "a" || results[1].ID != "c" || results[2].ID != "b" {
		t.Fatalf("sort order wrong: %v", results)
	}
}

func TestFilterMatch(t *testing.T) {
	meta := map[string]string{"source": "review", "agent": "cedar"}
	f := Filter("source", "review")
	if !f.matches(meta) {
		t.Fatal("filter should match")
	}
	f2 := Filter("source", "code")
	if f2.matches(meta) {
		t.Fatal("filter should not match")
	}
}

func TestCloneMetadataIsolated(t *testing.T) {
	meta := map[string]string{"source": "test"}
	cloned := cloneMetadata(meta)
	cloned["source"] = "changed"
	if meta["source"] != "test" {
		t.Fatalf("source metadata mutated: %q", meta["source"])
	}
}

func TestFilterExistsNotExists(t *testing.T) {
	meta := map[string]string{"owner": "x", "empty": ""}
	if !FilterExists("owner").matches(meta) || !FilterExists("empty").matches(meta) {
		t.Fatal("FilterExists should match present keys (including empty values)")
	}
	if FilterExists("missing").matches(meta) {
		t.Fatal("FilterExists should not match absent key")
	}
	if FilterNotExists("owner").matches(meta) {
		t.Fatal("FilterNotExists should not match present key")
	}
	if !FilterNotExists("missing").matches(meta) {
		t.Fatal("FilterNotExists should match absent key")
	}
	if !FilterNotExists("owner").matches(nil) {
		t.Fatal("FilterNotExists on nil meta should match")
	}
}

func TestFilterNotIn(t *testing.T) {
	f := FilterNotIn("tag", "a", "b")
	if f.matches(map[string]string{"tag": "a"}) || f.matches(map[string]string{"tag": "b"}) {
		t.Fatal("FilterNotIn should reject listed values")
	}
	if !f.matches(map[string]string{"tag": "c"}) {
		t.Fatal("FilterNotIn should accept unlisted value")
	}
	if !f.matches(map[string]string{}) || !f.matches(nil) {
		t.Fatal("FilterNotIn should accept absent key")
	}
}

func TestFilterRangeFloat(t *testing.T) {
	f := FilterRangeFloat("score", 0.5, 1.5)
	cases := map[string]bool{"0.5": true, "1.5": true, "1.0": true, "0.49": false, "1.51": false, "abc": false}
	for v, want := range cases {
		if got := f.matches(map[string]string{"score": v}); got != want {
			t.Fatalf("FilterRangeFloat(%q) = %v, want %v", v, got, want)
		}
	}
	if f.matches(map[string]string{}) {
		t.Fatal("FilterRangeFloat should not match absent key")
	}
}

func TestFilterRangeInt(t *testing.T) {
	f := FilterRangeInt("year", 2000, 2010)
	cases := map[string]bool{"2000": true, "2010": true, "2005": true, "1999": false, "2011": false, "2005.0": false, "x": false}
	for v, want := range cases {
		if got := f.matches(map[string]string{"year": v}); got != want {
			t.Fatalf("FilterRangeInt(%q) = %v, want %v", v, got, want)
		}
	}
}

func TestMetaIndexPushdownNewOps(t *testing.T) {
	m := newMetaIndex()
	m.SetSlot(0, map[string]string{"tag": "a", "year": "2005", "score": "0.7"})
	m.SetSlot(1, map[string]string{"tag": "b", "year": "1990", "score": "2.5"})
	m.SetSlot(2, map[string]string{"year": "2008"})
	m.SetSlot(3, map[string]string{"tag": "c", "year": "2009", "score": "x"})
	count := func(fs ...FilterOption) []int {
		bs, _ := m.Match(fs)
		return bs.Positions()
	}
	eq := func(got, want []int) bool {
		if len(got) != len(want) {
			return false
		}
		for i := range got {
			if got[i] != want[i] {
				return false
			}
		}
		return true
	}
	cases := []struct {
		name string
		fs   []FilterOption
		want []int
	}{
		{"exists", []FilterOption{FilterExists("tag")}, []int{0, 1, 3}},
		{"notExists", []FilterOption{FilterNotExists("tag")}, []int{2}},
		{"notIn", []FilterOption{FilterNotIn("tag", "a")}, []int{1, 2, 3}},
		{"rangeFloat", []FilterOption{FilterRangeFloat("score", 0.5, 1.0)}, []int{0}},
		{"rangeInt", []FilterOption{FilterRangeInt("year", 2000, 2008)}, []int{0, 2}},
		{"rangeIntCombo", []FilterOption{FilterRangeInt("year", 2000, 2010), FilterExists("tag")}, []int{0, 3}},
		{"notInNotExists", []FilterOption{FilterNotIn("year", "2005"), FilterNotExists("tag")}, []int{2}},
	}
	for _, tc := range cases {
		if got := count(tc.fs...); !eq(got, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestMetaIndexNumericNaNExcluded(t *testing.T) {
	m := newMetaIndex()
	m.SetSlot(0, map[string]string{"score": "0.7"})
	m.SetSlot(1, map[string]string{"score": "NaN"})
	m.SetSlot(2, map[string]string{"score": "2.5"})

	bs, _ := m.Match([]FilterOption{FilterRangeFloat("score", 0.5, 3.0)})
	got := bs.Positions()
	if len(got) != 2 || got[0] != 0 || got[1] != 2 {
		t.Fatalf("rangeFloat with NaN present: got %v, want [0 2]", got)
	}
}
