package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Khan/genqlient/graphql"
	"github.com/blampe/isbn"
	"github.com/blampe/rreading-glasses/hardcover"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// fakeHC answers queries from a fixed catalogue, and records what was asked.
type fakeHC struct {
	mu     sync.Mutex
	ops    []string
	works  []hardcover.WorkWithEditions
	series []hardcover.GetManySeriesSeries
	fail   map[string]int // Number of times to fail each operation.
}

func (f *fakeHC) count(op string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(slices.DeleteFunc(slices.Clone(f.ops), func(o string) bool { return o != op }))
}

func (f *fakeHC) total() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.ops)
}

func (f *fakeHC) MakeRequest(_ context.Context, req *graphql.Request, res *graphql.Response) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ops = append(f.ops, req.OpName)
	if f.fail[req.OpName] > 0 {
		f.fail[req.OpName]--
		return errors.New("upstream is unhappy")
	}

	var vars struct {
		AuthorID, Limit, Offset, BookID int64
		BookIDs, SeriesIDs              []int64
	}
	byt, _ := json.Marshal(req.Variables)
	if err := json.Unmarshal(byt, &vars); err != nil {
		return err
	}

	switch r := res.Data.(type) {
	case *hardcover.GetAuthorWorksResponse:
		for i, w := range f.works {
			if int64(i) >= vars.Offset && int64(i) < vars.Offset+vars.Limit {
				r.Books = append(r.Books, hardcover.GetAuthorWorksBooks{WorkWithEditions: w})
			}
		}
	case *hardcover.GetWorksResponse:
		for _, w := range slices.Backward(f.works) { // Not in the order requested.
			if slices.Contains(vars.BookIDs, w.Id) {
				r.Books = append(r.Books, hardcover.GetWorksBooks{WorkWithEditions: w})
			}
		}
	case *hardcover.GetWorkResponse:
		for _, w := range f.works {
			if w.Id == vars.BookID {
				r.Books_by_pk.WorkWithEditions = w
			}
		}
	case *hardcover.GetManySeriesResponse:
		if len(vars.SeriesIDs) > 100 {
			return fmt.Errorf("asked for %d series", len(vars.SeriesIDs))
		}
		for _, s := range f.series {
			if slices.Contains(vars.SeriesIDs, s.Id) {
				r.Series = append(r.Series, s)
			}
		}
	case *hardcover.SearchResponse:
		for _, w := range f.works {
			r.Search.Ids = append(r.Search.Ids, w.Id)
		}
	default:
		return fmt.Errorf("unexpected op %q", req.OpName)
	}
	return nil
}

// testWork returns a work whose first edition is its default.
func testWork(workID int64, authorID int64, editionIDs ...int64) hardcover.WorkWithEditions {
	by := hardcover.Contributions{Author: hardcover.ContributionsAuthorAuthors{
		AuthorInfo: hardcover.AuthorInfo{Id: authorID, Name: fmt.Sprintf("Author %d", authorID)},
	}}
	w := hardcover.WorkWithEditions{WorkInfo: hardcover.WorkInfo{
		Id:    workID,
		Title: fmt.Sprintf("Work %d", workID),
		DefaultEditions: hardcover.DefaultEditions{
			Id:            workID,
			Contributions: []hardcover.DefaultEditionsContributions{{Contributions: by}},
			Default_cover_edition: hardcover.DefaultEditionsDefault_cover_editionEditions{
				Id:            editionIDs[0],
				Contributions: []hardcover.DefaultEditionsDefault_cover_editionEditionsContributions{{Contributions: by}},
			},
		},
	}}
	for _, id := range editionIDs {
		w.Editions = append(w.Editions, hardcover.WorkWithEditionsEditions{EditionInfo: hardcover.EditionInfo{
			Id: id, Book_id: workID, Title: fmt.Sprintf("Edition %d", id),
		}})
	}
	return w
}

func inSeries(w hardcover.WorkWithEditions, seriesID int64) hardcover.WorkWithEditions {
	w.Book_series = append(w.Book_series, hardcover.WorkInfoBook_series{
		Position: 1, Series: hardcover.WorkInfoBook_seriesSeries{Id: seriesID, Name: "S"},
	})
	return w
}

func bookIDs(w workResource) []int64 {
	ids := []int64{}
	for _, b := range w.Books {
		ids = append(ids, b.ForeignID)
	}
	return ids
}

func cachedWork(t *testing.T, c cache[[]byte], key string) workResource {
	t.Helper()
	byt, ok := c.Get(t.Context(), key)
	require.True(t, ok, "%s isn't cached", key)
	var w workResource
	require.NoError(t, json.Unmarshal(byt, &w))
	return w
}

func TestHardcoverAuthorIsLoadedInBulk(t *testing.T) {
	t.Parallel()

	const works = 250
	hc := &fakeHC{}
	for i := int64(1); i <= works; i++ {
		// Editions are deliberately not in ID order.
		w := inSeries(testWork(i, 7, i*10+3, i*10+1, i*10+2), 1000+i)
		if i == 5 {
			w = testWork(i, 8, i*10) // Someone else's book which our author contributed to.
		}
		hc.works = append(hc.works, w)
		hc.series = append(hc.series, hardcover.GetManySeriesSeries{
			Id: 1000 + i, Name: fmt.Sprintf("Series %d", i),
			Book_series: []hardcover.GetManySeriesSeriesBook_series{{Book_id: i, Details: "1", Position: 1}},
		})
	}

	mem := newMemoryCache()
	getter, err := NewHardcoverGetter(mem, hc)
	require.NoError(t, err)
	ctrl, err := NewController(mem, getter, nil, nil)
	require.NoError(t, err)
	go ctrl.Run(t.Context())

	_, _, err = ctrl.GetAuthor(t.Context(), 7)
	require.NoError(t, err)

	var author AuthorResource
	require.Eventually(t, func() bool {
		byt, _, err := ctrl.GetAuthor(t.Context(), 7)
		return err == nil && json.Unmarshal(byt, &author) == nil && len(author.Works) == works-1
	}, 20*time.Second, 20*time.Millisecond)

	assert.True(t, slices.IsSortedFunc(author.Works, func(a, b workResource) int { return int(a.ForeignID - b.ForeignID) }))
	assert.Len(t, author.Series, works-1)
	for _, w := range author.Works {
		assert.NotEqual(t, int64(5), w.ForeignID)
		assert.Equal(t, w.ForeignID*10+3, w.BestBookID)
		assert.Equal(t, []int64{w.ForeignID*10 + 1, w.ForeignID*10 + 2, w.ForeignID*10 + 3}, bookIDs(w))
	}

	// One page for the author, three for the refresh, and a request for each
	// page's series. In particular nothing is requested per work.
	assert.Equal(t, 4, hc.count("GetAuthorWorks"))
	assert.Equal(t, 3, hc.count("GetManySeries"))
	assert.Equal(t, 7, hc.total())
}

func TestHardcoverSaveWork(t *testing.T) {
	t.Parallel()

	mem := newMemoryCache()
	getter, err := NewHardcoverGetter(mem, &fakeHC{})
	require.NoError(t, err)

	w := testWork(1, 7, 13, 11, 12, 14)
	for i := range w.Editions {
		w.Editions[i].Title = "Same"
	}
	w.Editions[3].Language.Code3 = "deu"
	w.Editions[0].Isbn_13 = "9780307762467"
	w.Editions[0].Asin = "B0192CTMYG"
	slices.Reverse(w.Editions) // The default has the lowest score.

	work, err := getter.saveWork(t.Context(), w)
	require.NoError(t, err)
	assert.Equal(t, []int64{13, 14}, bookIDs(work), "want the default and the translation")
	assert.Equal(t, int64(13), work.BestBookID)
	assert.Equal(t, []int64{13}, bookIDs(cachedWork(t, mem, BookKey(13))))

	parsed, err := isbn.Parse("9780307762467")
	require.NoError(t, err)
	for _, key := range []string{asinKey("B0192CTMYG"), isbnKey(*parsed)} {
		byt, ok := mem.Get(t.Context(), key)
		require.True(t, ok, key)
		assert.JSONEq(t, `{"editionId": 13}`, string(byt))
	}

	// An edition which was already being served isn't dropped as a duplicate.
	work.Books = append([]bookResource{{ForeignID: 11}}, work.Books...)
	byt, err := json.Marshal(work)
	require.NoError(t, err)
	mem.Set(t.Context(), WorkKey(1), byt, time.Hour)
	work, err = getter.saveWork(t.Context(), w)
	require.NoError(t, err)
	assert.Equal(t, []int64{11, 13, 14}, bookIDs(work))

	// Works without editions can't be served.
	w.Editions = nil
	_, err = getter.saveWork(t.Context(), w)
	require.Error(t, err)
	assert.NotErrorIs(t, err, errNotFound)
}

func TestHardcoverKeepsEditionsOverTheLimit(t *testing.T) {
	t.Parallel()

	mem := newMemoryCache()
	getter, err := NewHardcoverGetter(mem, &fakeHC{})
	require.NoError(t, err)

	ids := []int64{}
	for i := range int64(_hcEditionLimit) {
		ids = append(ids, 100+i)
	}
	byt, err := json.Marshal(workResource{ForeignID: 1, Books: []bookResource{{ForeignID: 5}}})
	require.NoError(t, err)

	mem.Set(t.Context(), WorkKey(1), byt, time.Hour)
	work, err := getter.saveWork(t.Context(), testWork(1, 7, ids...))
	require.NoError(t, err)
	assert.Equal(t, append([]int64{5}, ids...), bookIDs(work))

	// With one fewer we know we've seen all of them, so it was deleted.
	mem.Set(t.Context(), WorkKey(1), byt, time.Hour)
	work, err = getter.saveWork(t.Context(), testWork(1, 7, ids[1:]...))
	require.NoError(t, err)
	assert.Equal(t, ids[1:], bookIDs(work))
}

func TestHardcoverSearchLinksAuthor(t *testing.T) {
	t.Parallel()

	hc := &fakeHC{works: []hardcover.WorkWithEditions{testWork(1, 7, 10)}}
	mem := newMemoryCache()
	getter, err := NewHardcoverGetter(mem, hc)
	require.NoError(t, err)
	ctrl, err := NewController(mem, getter, nil, nil)
	require.NoError(t, err)
	go ctrl.Run(t.Context())

	_, _, err = ctrl.GetAuthor(t.Context(), 7)
	require.NoError(t, err)
	waitForDenorm(ctrl)

	// A new release is only found by searching for it.
	hc.mu.Lock()
	hc.works = append(hc.works, testWork(2, 7, 20))
	hc.mu.Unlock()
	mem.Set(t.Context(), AuthorKey(8), _missing, time.Hour)
	_, err = ctrl.Search(t.Context(), "new release")
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var author AuthorResource
		byt, _, err := ctrl.GetAuthor(t.Context(), 7)
		return err == nil && json.Unmarshal(byt, &author) == nil && len(author.Works) == 2
	}, 10*time.Second, 20*time.Millisecond)
}

func TestHardcoverAuthorBooksRetries(t *testing.T) {
	old := _hcRetries
	_hcRetries = []time.Duration{time.Millisecond, time.Millisecond}
	t.Cleanup(func() { _hcRetries = old })

	hc := &fakeHC{fail: map[string]int{"GetAuthorWorks": 2}, works: []hardcover.WorkWithEditions{testWork(1, 7, 10)}}
	getter, err := NewHardcoverGetter(newMemoryCache(), hc)
	require.NoError(t, err)
	for id, err := range getter.GetAuthorBooks(t.Context(), 7) {
		require.NoError(t, err)
		assert.Equal(t, int64(10), id)
	}

	hc.fail["GetAuthorWorks"] = 3
	n := 0
	for _, err := range getter.GetAuthorBooks(t.Context(), 7) {
		require.Error(t, err)
		n++
	}
	assert.Equal(t, 1, n)
}

func TestHardcoverIncompleteAuthorIsRetriedSoon(t *testing.T) {
	old := _hcRetries
	_hcRetries = nil
	t.Cleanup(func() { _hcRetries = old })

	hc := &fakeHC{}
	for i := range _hcAuthorPage + 50 {
		hc.works = append(hc.works, testWork(i+1, 7, 1000+i))
	}
	mem := newMemoryCache()
	getter, err := NewHardcoverGetter(mem, &failAfterFirstPage{fakeHC: hc})
	require.NoError(t, err)
	ctrl, err := NewController(mem, getter, nil, nil)
	require.NoError(t, err)
	go ctrl.Run(t.Context())

	_, _, err = ctrl.GetAuthor(t.Context(), 7)
	require.NoError(t, err)

	partial := func() bool {
		byt, ttl, ok := mem.GetWithTTL(t.Context(), AuthorKey(7))
		var author AuthorResource
		return ok && json.Unmarshal(byt, &author) == nil && len(author.Works) == int(_hcAuthorPage) &&
			ttl <= _incompleteTTL && ttl > _incompleteTTL-time.Minute
	}
	require.Eventually(t, partial, 20*time.Second, 20*time.Millisecond)
	time.Sleep(300 * time.Millisecond)
	assert.True(t, partial(), "something extended it again")
}

// failAfterFirstPage can only load the first page of an author's works.
type failAfterFirstPage struct{ *fakeHC }

func (f *failAfterFirstPage) MakeRequest(ctx context.Context, req *graphql.Request, res *graphql.Response) error {
	var vars struct{ Offset int64 }
	byt, _ := json.Marshal(req.Variables)
	_ = json.Unmarshal(byt, &vars)
	if vars.Offset > 0 {
		return errors.New("out of requests for today")
	}
	return f.fakeHC.MakeRequest(ctx, req, res)
}

func TestHardcoverAuthorWithoutBooks(t *testing.T) {
	t.Parallel()

	hc := &fakeHC{works: []hardcover.WorkWithEditions{testWork(1, 8, 10)}}
	getter, err := NewHardcoverGetter(newMemoryCache(), hc)
	require.NoError(t, err)
	_, err = getter.GetAuthor(t.Context(), 7)
	assert.ErrorIs(t, err, errNotFound)

	// A failure isn't the same as the author not existing.
	hc.fail = map[string]int{"GetAuthorWorks": 1}
	_, err = getter.GetAuthor(t.Context(), 7)
	require.Error(t, err)
	assert.NotErrorIs(t, err, errNotFound)
}

func TestHardcoverSearchIsBulk(t *testing.T) {
	t.Parallel()

	merged := testWork(2, 7, 20)
	merged.Canonical_id = 3
	hc := &fakeHC{works: []hardcover.WorkWithEditions{testWork(1, 7, 10), merged, testWork(3, 7, 30), testWork(4, 9, 40)}}
	getter, err := NewHardcoverGetter(newMemoryCache(), hc)
	require.NoError(t, err)

	results, err := getter.Search(t.Context(), "anything")
	require.NoError(t, err)
	got := [][3]int64{}
	for _, r := range results {
		got = append(got, [3]int64{r.WorkID, r.BookID, r.Author.ID})
	}
	assert.Equal(t, [][3]int64{{1, 10, 7}, {3, 30, 7}, {3, 30, 7}, {4, 40, 9}}, got)
	assert.LessOrEqual(t, hc.total(), 3)
}

func TestHardcoverGetWorkNeedsOneRequest(t *testing.T) {
	t.Parallel()

	hc := &fakeHC{works: []hardcover.WorkWithEditions{testWork(1, 7, 12, 11)}}
	getter, err := NewHardcoverGetter(newMemoryCache(), hc)
	require.NoError(t, err)

	byt, authorID, err := getter.GetWork(t.Context(), 1, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(7), authorID)
	var w workResource
	require.NoError(t, json.Unmarshal(byt, &w))
	assert.Equal(t, []int64{11, 12}, bookIDs(w))

	// Its editions are cached too.
	_, _, _, err = getter.GetBook(t.Context(), 11, nil)
	require.NoError(t, err)
	assert.Equal(t, 1, hc.total())
}

func TestHardcoverTitles(t *testing.T) {
	t.Parallel()

	type edition struct{ lang, title, subtitle string }
	tests := []struct {
		name            string
		title, subtitle string
		editions        []edition
		want, wantFull  string
	}{
		{
			name:  "subtitle from an unrelated edition",
			title: "Dune", subtitle: "Teacher's Book",
			editions: []edition{{"eng", "Dune", ""}, {"deu", "Dune", "Teacher's Book"}},
			want:     "Dune", wantFull: "Dune",
		},
		{
			name:  "subtitle from an English edition",
			title: "Thin Air", subtitle: "A Ghost Story",
			editions: []edition{{"eng", "Thin Air", "a ghost story"}},
			want:     "Thin Air", wantFull: "Thin Air: A Ghost Story",
		},
		{
			name:  "part of a word doesn't count",
			title: "Night Watch", subtitle: "Roman",
			editions: []edition{{"eng", "Night Watch", "A Romance"}},
			want:     "Night Watch", wantFull: "Night Watch",
		},
		{
			name:  "foreign title",
			title: "Príncipes de Irlanda", subtitle: "Novela",
			editions: []edition{{"spa", "Príncipes de Irlanda", ""}, {"eng", "The Princes of Ireland", "The Dublin Saga"}},
			want:     "The Princes of Ireland", wantFull: "Príncipes de Irlanda",
		},
		{
			name:     "title is on no edition",
			title:    "Hell Divers XI: Renegades",
			editions: []edition{{"eng", "Renegades", ""}, {"deu", "Abtrünnige", ""}},
			want:     "Hell Divers XI: Renegades", wantFull: "Hell Divers XI: Renegades",
		},
		{
			name:     "title is on an edition without a language",
			title:    "The Demon Princes",
			editions: []edition{{"eng", "The Star King", ""}, {"ita", "The Demon Princes", ""}, {"", "The Demon Princes", ""}},
			want:     "The Demon Princes", wantFull: "The Demon Princes",
		},
		{
			name:     "only foreign editions",
			title:    "Fünf Freunde",
			editions: []edition{{"deu", "Fünf Freunde und der Fluch", ""}},
			want:     "Fünf Freunde", wantFull: "Fünf Freunde",
		},
		{
			name:  "subtitle is already in the title",
			title: "Hell Divers VIII: King of the Wastes", subtitle: "King of the Wastes",
			editions: []edition{{"eng", "Hell Divers VIII", ""}},
			want:     "Hell Divers VIII: King of the Wastes", wantFull: "Hell Divers VIII: King of the Wastes",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ids := []int64{}
			for i := range tt.editions {
				ids = append(ids, int64(10+i))
			}
			w := testWork(1, 7, ids...)
			w.Title, w.Subtitle = tt.title, tt.subtitle
			for i, e := range tt.editions {
				w.Editions[i].Language.Code3, w.Editions[i].Title, w.Editions[i].Subtitle = e.lang, e.title, e.subtitle
			}
			work, editions, err := mapHardcoverWork(t.Context(), w, nil)
			require.NoError(t, err)
			for _, got := range append(editions, work) {
				assert.Equal(t, tt.want, got.Title)
				assert.Equal(t, tt.want, got.ShortTitle)
				assert.Equal(t, tt.wantFull, got.FullTitle)
			}
		})
	}
}

func TestHardcoverSubtitlesOnlyTellBooksApart(t *testing.T) {
	t.Parallel()

	named := func(id int64, title, subtitle string) hardcover.WorkWithEditions {
		w := inSeries(testWork(id, 7, id*10), 3)
		w.Title, w.Subtitle = title, subtitle
		w.Editions[0].Language.Code3, w.Editions[0].Title, w.Editions[0].Subtitle = "eng", title, subtitle
		return w
	}
	series := hardcover.GetManySeriesSeries{Id: 3, Name: "S"}
	hc := &fakeHC{series: []hardcover.GetManySeriesSeries{series}, works: []hardcover.WorkWithEditions{
		named(1, "Mort", ""), named(2, "Mort", "A Big Comic"), named(3, "Jingo", "A Discworld Novel"),
	}}
	mem := newMemoryCache()
	getter, err := NewHardcoverGetter(mem, hc)
	require.NoError(t, err)
	ctrl, err := NewController(mem, getter, nil, nil)
	require.NoError(t, err)
	go ctrl.Run(t.Context())

	_, _, err = ctrl.GetAuthor(t.Context(), 7)
	require.NoError(t, err)

	want := []string{"Jingo", "Mort", "Mort: A Big Comic"}
	titles := []string{}
	assert.Eventually(t, func() bool {
		byt, _, err := ctrl.GetAuthor(t.Context(), 7)
		var author AuthorResource
		if err != nil || json.Unmarshal(byt, &author) != nil {
			return false
		}
		titles = titles[:0]
		for _, w := range author.Works {
			titles = append(titles, w.Title)
		}
		slices.Sort(titles)
		return slices.Equal(want, titles)
	}, 10*time.Second, 20*time.Millisecond, "got %v", &titles)
}

func TestSearchLowercaseASIN(t *testing.T) {
	t.Parallel()

	hc := &fakeHC{}
	mem := newMemoryCache()
	getter, err := NewHardcoverGetter(mem, hc)
	require.NoError(t, err)
	ctrl, err := NewController(mem, getter, nil, nil)
	require.NoError(t, err)
	go ctrl.Run(t.Context())

	w := testWork(1, 7, 10)
	w.Editions[0].Asin = "B08G9PRS1K"
	_, err = getter.saveWork(t.Context(), w)
	require.NoError(t, err)

	results, err := ctrl.Search(t.Context(), "b08g9prs1k")
	require.NoError(t, err)
	require.Len(t, results, 1)
	assert.Equal(t, int64(1), results[0].WorkID)
	assert.Zero(t, hc.total(), "it was already cached")

	// "blindsight" has the length of an ASIN too.
	hc.works = append(hc.works, testWork(2, 7, 20))
	results, err = ctrl.Search(t.Context(), "blindsight")
	require.NoError(t, err)
	assert.Len(t, results, 1)
	assert.Equal(t, 1, hc.count("Search"))
	assert.Zero(t, hc.count("GetWorkByASINISBN"))
}

func TestSearchOnlyLinksHardcoverResults(t *testing.T) {
	t.Parallel()

	ctrl, getter, cache := newStaleTestController(t)
	work, err := json.Marshal(workResource{ForeignID: 1, Authors: []AuthorResource{{ForeignID: 7}}})
	require.NoError(t, err)
	cache.Set(t.Context(), WorkKey(1), work, time.Hour)
	cache.setExpired(AuthorKey(7), []byte(`{"ForeignId":7}`))
	cache.Set(t.Context(), WorkKey(2), work, time.Hour)
	cache.Set(t.Context(), AuthorKey(8), _missing, time.Hour)
	getter.EXPECT().Search(gomock.Any(), "x").Return([]SearchResource{
		{WorkID: 1, BookID: 10, Author: SearchResourceAuthor{ID: 7}},
		{WorkID: 2, BookID: 20, Author: SearchResourceAuthor{ID: 8}},
	}, nil)
	go ctrl.Run(t.Context())

	_, err = ctrl.Search(t.Context(), "x") // Fails if the author is requested.
	require.NoError(t, err)
	time.Sleep(200 * time.Millisecond)
	_, ttl, ok := cache.GetWithTTL(t.Context(), AuthorKey(8))
	assert.True(t, ok && ttl > 0, "the missing author was forgotten")
}

func TestHardcoverEditionIsNamedLikeItsWork(t *testing.T) {
	t.Parallel()

	mem := newMemoryCache()
	getter, err := NewHardcoverGetter(mem, &fakeHC{})
	require.NoError(t, err)
	w := testWork(1, 7, 10, 11)
	w.Title, w.Subtitle = "Dune", "Teacher's Book"
	for i := range w.Editions {
		w.Editions[i].Title, w.Editions[i].Language.Code3 = "Dune", "eng"
	}
	_, err = getter.saveWork(t.Context(), w)
	require.NoError(t, err)

	// Edition 11 was dropped as a duplicate.
	getter.gql = editionHC{w: w}
	byt, _, _, err := getter.GetBook(t.Context(), 11, nil)
	require.NoError(t, err)
	var got workResource
	require.NoError(t, json.Unmarshal(byt, &got))
	assert.Equal(t, "Dune", got.FullTitle)
	assert.Equal(t, []int64{11}, bookIDs(got))
}

// editionHC returns the last edition of a work.
type editionHC struct{ w hardcover.WorkWithEditions }

func (e editionHC) MakeRequest(_ context.Context, req *graphql.Request, res *graphql.Response) error {
	r, ok := res.Data.(*hardcover.GetEditionResponse)
	if !ok {
		return fmt.Errorf("unexpected op %q", req.OpName)
	}
	r.Editions_by_pk.EditionInfo = e.w.Editions[len(e.w.Editions)-1].EditionInfo
	r.Editions_by_pk.Book.WorkInfo = e.w.WorkInfo
	return nil
}

func TestHardcoverImage(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "https://assets.hardcover.app/a.jpg", hardcoverImage([]byte(`"https://assets.hardcover.app/a.jpg"`)))
	assert.Equal(t, "https://example.com/?a=1&b=2", hardcoverImage([]byte(`"https://example.com/?a=1\u0026b=2"`)))
	for _, raw := range []string{`null`, ``, `{}`} {
		assert.Empty(t, hardcoverImage([]byte(raw)), raw)
	}

	getter, err := NewHardcoverGetter(newMemoryCache(), &fakeHC{})
	require.NoError(t, err)
	w := testWork(1, 7, 11)
	w.Cached_image = json.RawMessage(`null`)
	work, err := getter.saveWork(t.Context(), w)
	require.NoError(t, err)
	assert.Empty(t, work.Books[0].ImageURL)
}
