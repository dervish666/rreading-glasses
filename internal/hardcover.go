package internal

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/Khan/genqlient/graphql"
	"github.com/blampe/isbn"
	"github.com/blampe/rreading-glasses/hardcover"
)

// HCGetter implements a Getter using the Hardcover API as its source. It
// attempts to minimize upstream HEAD requests (to resolve book/work IDs) by
// relying on HC's raw external data.
type HCGetter struct {
	cache cache[[]byte]
	gql   graphql.Client
}

var _ getter = (*HCGetter)(nil)

// NewHardcoverGetter returns a new Getter backed by Hardcover.
func NewHardcoverGetter(cache cache[[]byte], gql graphql.Client) (*HCGetter, error) {
	return &HCGetter{cache: cache, gql: gql}, nil
}

// Search hits the GraphQL endpoint to fetch relevant work IDs and then fetches
// those in order to return the necessary edition and author IDs to the client.
func (g *HCGetter) Search(ctx context.Context, query string) ([]SearchResource, error) {
	workIDs := []int64{}

	// Try a lookup by ASIN/ISBN if the query looks like one
	asin, isASIN := parseASIN(query)
	if isASIN || isbn.Validate(query) {
		if isASIN {
			query = asin
		}
		resp, err := hardcover.GetWorkByASINISBN(ctx, g.gql, query)
		if err != nil {
			return nil, fmt.Errorf("looking up: %w", err)
		}
		for _, e := range resp.Editions {
			workIDs = append(workIDs, e.Book_id)
		}
	} else {
		// Otherwise do a normal search.
		resp, err := hardcover.Search(ctx, g.gql, query)
		if err != nil {
			return nil, fmt.Errorf("searching: %w", err)
		}
		workIDs = resp.Search.Ids
	}

	results := []SearchResource{}
	if len(workIDs) == 0 {
		return results, nil
	}

	// Fetch every hit with one query.
	resp, err := hardcover.GetWorks(ctx, g.gql, workIDs)
	if err != nil {
		return nil, fmt.Errorf("getting search results: %w", err)
	}
	hits := map[int64]hardcover.WorkWithEditions{}
	for _, b := range resp.Books {
		hits[b.Id] = b.WorkWithEditions
	}

	for _, workID := range workIDs {
		hit, ok := hits[workID]
		if !ok {
			continue
		}

		var workRsc workResource
		if hit.Canonical_id != 0 {
			// Merged into another work, so look that one up instead.
			bytes, _, err := g.GetWork(ctx, hit.Canonical_id, nil)
			if err != nil {
				Log(ctx).Warn("problem getting canonical work", "workID", workID, "err", err)
				continue
			}
			if err := json.Unmarshal(bytes, &workRsc); err != nil {
				Log(ctx).Warn("problem unmarshaling canonical work", "workID", workID, "err", err)
				continue
			}
		} else {
			workRsc, err = g.saveWork(ctx, hit)
			if err != nil {
				Log(ctx).Warn("skipping search result", "workID", workID, "err", err)
				continue
			}
		}

		if len(workRsc.Authors) == 0 {
			Log(ctx).Warn("work is missing an author", "workID", workID)
			continue
		}

		results = append(results, SearchResource{
			BookID: workRsc.BestBookID,
			WorkID: workRsc.ForeignID,
			Author: SearchResourceAuthor{
				ID: workRsc.Authors[0].ForeignID,
			},
		})
	}

	return results, nil
}

// GetWork returns a work with its editions. The editions are already in the
// response so they're saved here instead of with the callback, which would load
// them again one at a time.
func (g *HCGetter) GetWork(ctx context.Context, workID int64, _ editionsCallback) ([]byte, int64, error) {
	if workID == 0 {
		return nil, 0, errors.Join(errBadRequest, errors.New("work ID missing"))
	}

	workBytes, ttl, ok := g.cache.GetWithTTL(ctx, WorkKey(workID))
	if ok && ttl > 0 {
		return workBytes, 0, nil
	}

	Log(ctx).Debug("getting work", "workID", workID)

	resp, err := hardcover.GetWork(ctx, g.gql, workID)
	if err != nil {
		return nil, 0, fmt.Errorf("getting work: %w", err)
	}

	if resp.Books_by_pk.Id == 0 {
		return nil, 0, errors.Join(errNotFound, fmt.Errorf("invalid work info"))
	}

	if resp.Books_by_pk.Canonical_id != 0 {
		return g.GetWork(ctx, resp.Books_by_pk.Canonical_id, nil)
	}

	workRsc, err := g.saveWork(ctx, resp.Books_by_pk.WorkWithEditions)
	if err != nil {
		return nil, 0, err
	}

	workBytes, err = json.Marshal(workRsc)
	if err != nil {
		return nil, 0, fmt.Errorf("marshaling work: %w", err)
	}

	return workBytes, workRsc.Authors[0].ForeignID, nil
}

// saveWork maps a work and its editions and caches all of them, so that nothing
// needs to be requested again for them.
func (g *HCGetter) saveWork(ctx context.Context, w hardcover.WorkWithEditions) (workResource, error) {
	// Keep whichever editions we were already serving, even if they look like
	// duplicates, because clients might be using them.
	keep := map[int64]struct{}{}
	var cached workResource
	if cachedBytes, ok := g.cache.Get(ctx, WorkKey(w.Id)); ok && !slices.Equal(cachedBytes, _missing) {
		if err := json.Unmarshal(cachedBytes, &cached); err != nil {
			Log(ctx).Warn("problem unmarshaling cached work", "workID", w.Id, "err", err)
		}
		for _, b := range cached.Books {
			keep[b.ForeignID] = struct{}{}
		}
	}

	work, editions, err := mapHardcoverWork(ctx, w, keep)
	if err != nil {
		return workResource{}, err
	}

	// If we weren't given every edition then one which is missing might still
	// exist, so carry it over.
	if len(w.Editions) >= _hcEditionLimit {
		for _, b := range cached.Books {
			if !slices.ContainsFunc(w.Editions, func(e hardcover.WorkWithEditionsEditions) bool { return e.Id == b.ForeignID }) {
				work.Books = append(work.Books, b)
			}
		}
		slices.SortFunc(work.Books, func(a, b bookResource) int { return cmp.Compare(a.ForeignID, b.ForeignID) })
	}

	for _, e := range editions {
		out, err := json.Marshal(e)
		if err != nil {
			return workResource{}, fmt.Errorf("marshaling edition: %w", err)
		}
		book := e.Books[0]
		g.cache.Set(ctx, BookKey(book.ForeignID), out, fuzz(_editionTTL, 2.0))

		lookup, err := json.Marshal(lookupResource{EditionID: book.ForeignID})
		if err != nil {
			return workResource{}, fmt.Errorf("marshaling lookup: %w", err)
		}
		if _asin.Match([]byte(book.Asin)) {
			g.cache.Set(ctx, asinKey(book.Asin), lookup, 24*time.Hour*365)
		}
		if parsed, err := isbn.Parse(book.Isbn13); err == nil && parsed != nil {
			g.cache.Set(ctx, isbnKey(*parsed), lookup, 24*time.Hour*365)
		}
	}

	out, err := json.Marshal(work)
	if err != nil {
		return workResource{}, fmt.Errorf("marshaling work: %w", err)
	}
	g.cache.Set(ctx, WorkKey(work.ForeignID), out, fuzz(_workTTL, 1.5))

	return work, nil
}

// mapHardcoverWork returns a work with all of its distinct editions, and each
// of those editions wrapped in a work of its own. Editions with the same title,
// language and medium are dropped unless their ID is in keep.
func mapHardcoverWork(ctx context.Context, w hardcover.WorkWithEditions, keep map[int64]struct{}) (workResource, []workResource, error) {
	author, err := bestAuthor(hardcover.AsContributions(w.Contributions))
	if err != nil {
		return workResource{}, nil, err
	}
	if len(w.Editions) == 0 {
		// The work does exist, so don't let this be mistaken for a 404.
		return workResource{}, nil, errors.Join(errBadRequest, errors.New("no editions"))
	}

	// Put the best edition first so it's never dropped as a duplicate. If the
	// work doesn't have a usable default we'll go with the highest score.
	bestID := bestHardcoverEdition(w.DefaultEditions, author.Id)
	ordered := slices.Clone(w.Editions)
	slices.SortStableFunc(ordered, func(a, b hardcover.WorkWithEditionsEditions) int {
		return cmp.Compare(btoi(b.Id == bestID), btoi(a.Id == bestID))
	})

	seen := map[editionDedupe]struct{}{}
	editions := []workResource{}
	for _, e := range ordered {
		key := editionDedupe{
			title:    strings.ToUpper(e.Title),
			language: e.Language.Code3,
			audio:    e.Audio_seconds != 0,
		}
		_, dupe := seen[key]
		_, kept := keep[e.Id]
		if dupe && !kept {
			continue // Already saw an edition similar to this one.
		}
		seen[key] = struct{}{}

		edition, err := mapHardcoverToWorkResource(ctx, e.EditionInfo, w.WorkInfo)
		if err != nil {
			return workResource{}, nil, fmt.Errorf("mapping edition %d: %w", e.Id, err)
		}
		edition.BestBookID = ordered[0].Id
		editions = append(editions, edition)
	}

	title, fullTitle := hardcoverTitles(editions)
	for idx := range editions {
		editions[idx].Title = title
		editions[idx].ShortTitle = title
		editions[idx].FullTitle = fullTitle
	}

	work := editions[0]
	work.Books = []bookResource{}
	for _, e := range editions {
		work.Books = append(work.Books, e.Books[0])
	}
	slices.SortFunc(work.Books, func(a, b bookResource) int { return cmp.Compare(a.ForeignID, b.ForeignID) })

	return work, editions, nil
}

// hardcoverImage returns the URL in a cached_image field, which is a JSON null
// for books and authors without a picture.
func hardcoverImage(raw json.RawMessage) string {
	var url string
	_ = json.Unmarshal(raw, &url)
	return url
}

// joinSubtitle returns the title, and the title with its subtitle.
func joinSubtitle(title, subtitle string) (string, string) {
	title, subtitle = strings.TrimSpace(title), strings.TrimSpace(subtitle)
	if subtitle == "" || strings.Contains(strings.ToUpper(title), strings.ToUpper(subtitle)) {
		return title, title
	}
	return title, title + ": " + subtitle
}

// hardcoverTitles picks the names for a work, given one resource per edition
// with the best edition first. Hardcover fills in a work's title and subtitle
// from any of its editions, so "Dune" has the subtitle "Teacher's Book" and
// "The Princes of Ireland" is called "Príncipes de Irlanda".
//
// Plenty of editions have the wrong language or none, so we only replace a
// title when a foreign edition has it and no other edition does.
func hardcoverTitles(editions []workResource) (title string, fullTitle string) {
	title, fullTitle = editions[0].Title, editions[0].FullTitle

	english, unknown, foreign := []bookResource{}, []bookResource{}, []bookResource{}
	for _, e := range editions {
		switch b := e.Books[0]; b.Language {
		case "eng":
			english = append(english, b)
		case "":
			unknown = append(unknown, b)
		default:
			foreign = append(foreign, b)
		}
	}
	if len(english) == 0 {
		return title, fullTitle
	}

	on := func(books []bookResource, s string) bool {
		s = looseTitle(s)
		return s == "" || slices.ContainsFunc(books, func(b bookResource) bool {
			return strings.Contains(looseTitle(b.FullTitle), s)
		})
	}

	if on(foreign, title) && !on(english, title) && !on(unknown, title) {
		idx := slices.IndexFunc(english, func(b bookResource) bool { return looseTitle(b.ShortTitle) != "" })
		if idx == -1 {
			return title, fullTitle
		}
		// If this isn't unique we'll fall back to Hardcover's title.
		return strings.TrimSpace(english[idx].ShortTitle), title
	}
	if !on(english, strings.TrimPrefix(fullTitle, title+": ")) {
		return title, title
	}
	return title, fullTitle
}

// looseTitle lowercases a title and drops its punctuation. The padding keeps
// "Roman" from being found in "Romance".
func looseTitle(s string) string {
	s = strings.ToLower(strings.NewReplacer("'", "", "’", "").Replace(s))
	words := strings.FieldsFunc(s, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	if len(words) == 0 {
		return ""
	}
	return " " + strings.Join(words, " ") + " "
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// GetBook looks up a GR book (edition) in Hardcover's mappings.
func (g *HCGetter) GetBook(ctx context.Context, editionID int64, _ editionsCallback) ([]byte, int64, int64, error) {
	if editionID == 0 {
		return nil, 0, 0, errors.Join(errBadRequest, errors.New("edition missing ID"))
	}

	workBytes, ttl, ok := g.cache.GetWithTTL(ctx, BookKey(editionID))
	if ok && ttl > 0 {
		return workBytes, 0, 0, nil
	}

	Log(ctx).Debug("getting edition", "editionID", editionID)

	resp, err := hardcover.GetEdition(ctx, g.gql, editionID)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("getting book: %w", err)
	}
	work := resp.Editions_by_pk.Book.WorkInfo

	if work.Id == 0 {
		return nil, 0, 0, errors.Join(errNotFound, fmt.Errorf("edition without work info"))
	}

	workRsc, err := mapHardcoverToWorkResource(ctx, resp.Editions_by_pk.EditionInfo, work)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("mapping for book: %w", err)
	}

	// Name it the same as the work, which has all of the editions to go by.
	if byt, _, err := g.GetWork(ctx, workRsc.ForeignID, nil); err == nil {
		var w workResource
		if err := json.Unmarshal(byt, &w); err == nil && w.ForeignID == workRsc.ForeignID {
			workRsc.Title, workRsc.ShortTitle, workRsc.FullTitle = w.Title, w.ShortTitle, w.FullTitle
		}
	}

	out, err := json.Marshal(workRsc)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("marshaling work: %w", err)
	}

	if len(workRsc.Authors) == 0 {
		Log(ctx).Warn("missing author", "editionID", editionID)
		return nil, 0, 0, errors.Join(errNotFound, errors.New("missing author"))
	}

	return out, workRsc.ForeignID, workRsc.Authors[0].ForeignID, nil
}

func mapHardcoverToWorkResource(ctx context.Context, edition hardcover.EditionInfo, work hardcover.WorkInfo) (workResource, error) {
	if edition.Id == 0 || work.Id == 0 {
		return workResource{}, errors.Join(errBadRequest, errors.New("missing ID"))
	}

	tags := []struct {
		Tag string `json:"tag"`
	}{}
	genres := []string{}

	_ = json.Unmarshal(work.Cached_tags, &tags)
	for _, t := range tags {
		genres = append(genres, t.Tag)
	}
	if len(genres) == 0 {
		genres = []string{"none"}
	}

	series := []SeriesResource{}
	for _, s := range work.Book_series {
		series = append(series, SeriesResource{
			Title:       s.Series.Name,
			ForeignID:   s.Series.Id,
			Description: s.Series.Description,

			LinkItems: []seriesWorkLinkResource{{
				PositionInSeries: fmt.Sprint(s.Position),
				SeriesPosition:   int(s.Position), // TODO: What's the difference b/t placement?
				ForeignWorkID:    work.Id,
				Primary:          false, // TODO: What is this?
			}},
		})
	}

	editionDescription := work.Description // edition.Description is no longer populated.
	if editionDescription == "" {
		editionDescription = "N/A" // Must be set?
	}

	editionTitle := edition.Title
	editionFullTitle := editionTitle
	editionSubtitle := edition.Subtitle

	if editionSubtitle != "" {
		editionTitle = strings.ReplaceAll(editionTitle, ": "+editionSubtitle, "")
		editionFullTitle = editionTitle + ": " + editionSubtitle
	}

	bookRsc := bookResource{
		ForeignID:   edition.Id,
		Asin:        edition.Asin,
		Description: editionDescription,
		Isbn13:      edition.Isbn_13,
		Title:       editionTitle,

		FullTitle:          editionFullTitle,
		ShortTitle:         editionTitle,
		Language:           edition.Language.Code3,
		Format:             edition.Edition_format,
		EditionInformation: edition.Edition_information, // TODO: Is this used anywhere?
		Publisher:          edition.Publisher.Name,      // TODO: Ignore books without publishers?
		ImageURL:           hardcoverImage(work.Cached_image),
		IsEbook:            edition.Edition_format == "ebook" || edition.Edition_format == "Kindle Edition",
		NumPages:           edition.Pages,
		RatingCount:        work.Ratings_count,
		RatingSum:          int64(float64(work.Ratings_count) * work.Rating),
		AverageRating:      work.Rating,
		URL:                "https://hardcover.app/books/" + work.Slug,
		ReleaseDate:        hcReleaseDate(edition.Release_date),
		ReleaseDateRaw:     edition.Release_date,

		// TODO: Grab release date from book if absent

		// TODO: Omitting release date is a way to essentially force R to hide
		// the book from the frontend while allowing the user to still add it
		// via search. Better UX depending on what you're after.
	}

	author, err := bestAuthor(hardcover.AsContributions(work.Contributions))
	if err != nil {
		return workResource{}, err
	}

	authorDescription := "N/A" // Must be set?
	if author.Bio != "" {
		authorDescription = author.Bio
	}

	authorRsc := AuthorResource{
		Name:        author.Name,
		ForeignID:   author.Id,
		URL:         "https://hardcover.app/authors/" + author.Slug,
		ImageURL:    hardcoverImage(author.Cached_image),
		Description: authorDescription,
		Series:      series, // TODO:: Doesn't fully work yet #17.
	}

	workTitle, workFullTitle := joinSubtitle(work.Title, work.Subtitle)

	workRsc := workResource{
		Title:          workTitle,
		FullTitle:      workFullTitle,
		ShortTitle:     workTitle,
		ForeignID:      work.Id,
		BestBookID:     bestHardcoverEdition(work.DefaultEditions, author.Id),
		URL:            "https://hardcover.app/books/" + work.Slug,
		ReleaseDate:    hcReleaseDate(work.Release_date),
		ReleaseDateRaw: work.Release_date,
		Series:         series,
		Genres:         genres,
		RelatedWorks:   []int{},

		RatingCount:   work.Ratings_count,
		RatingSum:     int64(float64(work.Ratings_count) * work.Rating),
		AverageRating: work.Rating,
	}

	bookRsc.Contributors = []contributorResource{{ForeignID: author.Id, Role: "Author"}}
	authorRsc.Works = []workResource{workRsc}
	workRsc.Authors = []AuthorResource{authorRsc}
	workRsc.Books = []bookResource{bookRsc} // TODO: Add best book here as well?

	return workRsc, nil
}

// _hcAuthorPage is how many works we request at a time. Hardcover returned 200
// works with their editions in about a second, but that's already 4MB.
const _hcAuthorPage = int64(100)

// _hcEditionLimit is the limit in the WorkWithEditions fragment.
const _hcEditionLimit = 200

// _hcRetries is how long to wait before each retry of an author's works.
var _hcRetries = []time.Duration{5 * time.Second, 30 * time.Second}

// hcRetry calls f until it succeeds or there are no more waits.
func hcRetry(ctx context.Context, waits []time.Duration, f func() error) error {
	err := f()
	for _, wait := range waits {
		if err == nil {
			return nil
		}
		Log(ctx).Warn("retrying", "err", err, "wait", wait.String())
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(wait):
		}
		err = f()
	}
	return err
}

// getAuthorPage fetches one page of an author's works, with their editions and
// series, and caches all of it. Only works with this author as their primary
// author are returned. The boolean is false if this was the last page.
func (g *HCGetter) getAuthorPage(ctx context.Context, authorID int64, offset int64, retries []time.Duration) ([]workResource, bool, error) {
	var resp *hardcover.GetAuthorWorksResponse
	err := hcRetry(ctx, retries, func() (err error) {
		resp, err = hardcover.GetAuthorWorks(ctx, g.gql, authorID, _hcAuthorPage, offset)
		return err
	})
	if err != nil {
		return nil, false, fmt.Errorf("getting author works: %w", err)
	}

	works := []workResource{}
	for _, b := range resp.Books {
		author, err := bestAuthor(hardcover.AsContributions(b.Contributions))
		if err != nil || author.Id != authorID {
			continue // Ignore anything that doesn't have this as the primary author.
		}
		work, err := g.saveWork(ctx, b.WorkWithEditions)
		if err != nil {
			Log(ctx).Debug("skipping work", "workID", b.Id, "authorID", authorID, "err", err)
			continue
		}
		works = append(works, work)
	}

	if err := g.saveSeries(ctx, works, retries); err != nil {
		// Not fatal, they'll be fetched one by one if they're needed.
		Log(ctx).Warn("problem getting author's series", "authorID", authorID, "err", err)
	}

	return works, int64(len(resp.Books)) >= _hcAuthorPage, nil
}

// saveSeries fetches and caches any series the works belong to, unless we have
// them and they'll outlast the author. If they expired first they'd all have to
// be fetched one by one the next time a work is added to the author.
func (g *HCGetter) saveSeries(ctx context.Context, works []workResource, retries []time.Duration) error {
	seriesIDs := []int64{}
	for _, w := range works {
		for _, s := range w.Series {
			seriesIDs = append(seriesIDs, s.ForeignID)
		}
	}
	slices.Sort(seriesIDs)
	seriesIDs = slices.DeleteFunc(slices.Compact(seriesIDs), func(id int64) bool {
		_, ttl, ok := g.cache.GetWithTTL(ctx, seriesKey(id))
		return ok && ttl > _authorTTL*3/2
	})

	for ids := range slices.Chunk(seriesIDs, 100) {
		var resp *hardcover.GetManySeriesResponse
		err := hcRetry(ctx, retries, func() (err error) {
			resp, err = hardcover.GetManySeries(ctx, g.gql, ids)
			return err
		})
		if err != nil {
			return fmt.Errorf("getting %d series: %w", len(ids), err)
		}
		for _, s := range resp.Series {
			if len(s.Book_series) >= 1000 {
				continue // There's more of it, so leave it for GetSeries.
			}
			books := []hardcover.GetSeriesSeries_by_pkSeriesBook_series{}
			for _, bs := range s.Book_series {
				books = append(books, hardcover.GetSeriesSeries_by_pkSeriesBook_series(bs))
			}
			links, _ := seriesLinks(books, 0)
			out, err := json.Marshal(SeriesResource{
				Title:       s.Name,
				Description: s.Description,
				ForeignID:   s.Id,
				LinkItems:   links,
			})
			if err != nil {
				return fmt.Errorf("marshaling series: %w", err)
			}
			g.cache.Set(ctx, seriesKey(s.Id), out, _seriesTTL)
		}
	}
	return nil
}

// GetAuthorBooks returns the best edition of all the author's works. The works
// are cached before they're returned, so looking them up is free.
func (g *HCGetter) GetAuthorBooks(ctx context.Context, authorID int64) iter.Seq2[int64, error] {
	return func(yield func(int64, error) bool) {
		for offset := int64(0); ; offset += _hcAuthorPage {
			works, more, err := g.getAuthorPage(ctx, authorID, offset, _hcRetries)
			if err != nil {
				yield(0, fmt.Errorf("getting works from %d: %w", offset, err))
				return
			}

			for _, w := range works {
				if !yield(w.BestBookID, nil) {
					return
				}
			}

			if !more {
				return
			}
		}
	}
}

// Recommendations returns trending work IDs from the past week.
func (g *HCGetter) Recommendations(ctx context.Context, page int64) (RecommentationsResource, error) {
	now := time.Now()
	lastWeek := now.Add(-7 * 24 * time.Hour)
	if page < 1 {
		return RecommentationsResource{}, fmt.Errorf("page must be gte 1")
	}

	recommended, err := hardcover.GetRecommended(ctx, g.gql, lastWeek.String(), now.String(), 100, 100*(page-1))
	if err != nil {
		return RecommentationsResource{}, fmt.Errorf("getting recommended: %w", err)
	}

	return RecommentationsResource{WorkIDs: recommended.Books_trending.WorkIDs}, nil
}

func bestHardcoverEdition(defaults hardcover.DefaultEditions, expectedAuthorID int64) int64 {
	author, err := bestAuthor(hardcover.AsContributions(defaults.Contributions))
	if err != nil {
		Log(context.TODO()).Warn("no author", "workID", defaults.Id)
		return 0
	}
	if expectedAuthorID != 0 && expectedAuthorID != author.Id {
		Log(context.TODO()).Warn("author mismatch", "expected", expectedAuthorID, "got", author.Id, "workID", defaults.Id)
		return 0
	}

	cover := defaults.Default_cover_edition
	if cover.Id != 0 {
		coverAuthor, _ := bestAuthor(hardcover.AsContributions(cover.Contributions))
		if coverAuthor.Id == author.Id {
			return cover.Id
		}
	}

	ebook := defaults.Default_ebook_edition
	if ebook.Id != 0 {
		ebookAuthor, _ := bestAuthor(hardcover.AsContributions(ebook.Contributions))
		if ebookAuthor.Id == author.Id {
			return ebook.Id
		}
	}

	audio := defaults.Default_cover_edition
	if audio.Id != 0 {
		audioAuthor, _ := bestAuthor(hardcover.AsContributions(audio.Contributions))
		if audioAuthor.Id == author.Id {
			return audio.Id
		}
	}

	physical := defaults.Default_physical_edition
	if physical.Id != 0 {
		physicalAuthor, _ := bestAuthor(hardcover.AsContributions(physical.Contributions))
		if physicalAuthor.Id == author.Id {
			return physical.Id
		}
	}

	if len(defaults.Fallback) == 0 {
		Log(context.TODO()).Warn("no editions", "workID", defaults.Id)
		return 0
	}

	if len(defaults.Fallback) > 1 {
		Log(context.TODO()).Warn("ambiguous editions", "workID", defaults.Id)
		return 0
	}

	return defaults.Fallback[0].Id
}

func bestAuthor(contributions []hardcover.Contributions) (hardcover.ContributionsAuthorAuthors, error) {
	if len(contributions) == 0 {
		return hardcover.ContributionsAuthorAuthors{}, errors.Join(errNotFound, fmt.Errorf("no contributions"))
	}
	for _, c := range contributions {
		switch strings.ToLower(c.Contribution) {
		// This field seems unstructured...
		case "pseudonym",
			"translator",
			"narrator", "reading",
			"adaptation",
			"illustrator", "illustrations", "ilustrator",
			"contributor & illustrator",
			"writer/illustrator", "writer, illustrator", "writer, editor",
			"brand",
			"visual art",
			"character design",
			"artist",
			"cover", "cover art", "cover artist",
			"text", "writer", "writer, editior", "author & editor", // keep?
			"penciler", "penciller", "inker", "colourist", "letterer", "colorist",
			"contributor", "contributer",
			"guion", "dibujo",
			"foreword", "foreward", "introduction", "introduction/contributor",
			"editor/introduction", "editor", "editor and contributor", "editor/contributor", "editor / contributor", "editor,contributor":
			continue
		case "", "author", "author/narrator":
			// "Primary" authors seem to almost never have this set.
			return c.Author, nil
		default:
			continue
		}
	}
	return hardcover.ContributionsAuthorAuthors{}, errors.Join(errNotFound, fmt.Errorf("no valid contribution"))
}

// GetAuthor looks up an author on Hardcover.
func (g *HCGetter) GetAuthor(ctx context.Context, authorID int64) ([]byte, error) {
	Log(ctx).Debug("getting author", "authorID", authorID)

	if authorID == 0 {
		return nil, errors.Join(errBadRequest, errors.New("author ID missing"))
	}

	for offset := int64(0); ; offset += _hcAuthorPage {
		works, more, err := g.getAuthorPage(ctx, authorID, offset, nil) // Someone's waiting, so don't retry.
		if err != nil {
			return nil, err
		}
		if len(works) == 0 && more {
			continue // Mostly a contributor to other people's books.
		}
		if len(works) == 0 {
			Log(ctx).Warn("no valid works found", "authorID", authorID)
			return nil, errors.Join(errNotFound, fmt.Errorf("no valid works found"))
		}

		author := works[0].Authors[0]
		slices.SortFunc(works, func(a, b workResource) int { return cmp.Compare(a.ForeignID, b.ForeignID) })
		author.Works = works
		author.Series = g.cachedSeries(ctx, works)

		return json.Marshal(author)
	}
}

// cachedSeries returns the series we have for the given works.
func (g *HCGetter) cachedSeries(ctx context.Context, works []workResource) []SeriesResource {
	series := map[int64]SeriesResource{}
	for _, w := range works {
		for _, s := range w.Series {
			if _, ok := series[s.ForeignID]; ok {
				continue
			}
			seriesBytes, ok := g.cache.Get(ctx, seriesKey(s.ForeignID))
			if !ok || slices.Equal(seriesBytes, _missing) {
				continue
			}
			var ss SeriesResource
			if err := json.Unmarshal(seriesBytes, &ss); err != nil {
				Log(ctx).Warn("problem unmarshaling series", "seriesID", s.ForeignID, "err", err)
				continue
			}
			series[s.ForeignID] = ss
		}
	}
	return slices.SortedFunc(maps.Values(series), func(a, b SeriesResource) int { return cmp.Compare(a.ForeignID, b.ForeignID) })
}

// seriesLinks maps a series' books, which must be sorted by position and then
// popularity. Less popular books are skipped if they share a position. The last
// position is returned so the next page can continue from it.
func seriesLinks(books []hardcover.GetSeriesSeries_by_pkSeriesBook_series, lastPosition float32) ([]seriesWorkLinkResource, float32) {
	links := []seriesWorkLinkResource{}
	for _, bs := range books {
		if lastPosition > 0 && bs.Position == lastPosition {
			continue
		}
		links = append(links, seriesWorkLinkResource{
			ForeignWorkID:    bs.Book_id,
			PositionInSeries: bs.Details,
			SeriesPosition:   int(bs.Position),
			Primary:          bs.Featured,
		})
		lastPosition = bs.Position
	}
	return links, lastPosition
}

// GetSeries returns a series with all of its works.
func (g *HCGetter) GetSeries(ctx context.Context, seriesID int64) (*SeriesResource, error) {
	seriesRsc := &SeriesResource{
		LinkItems: []seriesWorkLinkResource{},
	}

	limit, offset := int64(1000), int64(0)

	var lastPosition float32

	// Max out at 3k for the series.
	for offset < 3*limit {
		series, err := hardcover.GetSeries(ctx, g.gql, seriesID, limit, offset)
		if err != nil {
			return nil, fmt.Errorf("getting series %d: %w", seriesID, err)
		}

		if series.Series_by_pk.Id == 0 {
			return nil, errors.Join(errNotFound, fmt.Errorf("invalid series"))
		}

		seriesRsc.Title = series.Series_by_pk.Name
		seriesRsc.Description = series.Series_by_pk.Description
		seriesRsc.ForeignID = series.Series_by_pk.Id

		if len(series.Series_by_pk.Book_series) == 0 {
			break
		}

		links, last := seriesLinks(series.Series_by_pk.Book_series, lastPosition)
		seriesRsc.LinkItems = append(seriesRsc.LinkItems, links...)
		lastPosition = last

		if len(seriesRsc.LinkItems) >= int(series.Series_by_pk.Books_count) {
			break
		}

		offset += limit
	}

	return seriesRsc, nil
}

func hcReleaseDate(d string) string {
	if strings.HasSuffix(d, "BC") {
		return "0001-01-01"
	}
	t, err := time.Parse(time.DateOnly, d)
	if err != nil {
		return ""
	}
	if t.Year() > 9999 {
		return ""
	}
	return d
}
