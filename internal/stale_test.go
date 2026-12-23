package internal

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Khan/genqlient/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

var errForbidden = statusErr(http.StatusForbidden)

// expiringCache keeps expired entries around, like the postgres cache does.
type expiringCache struct {
	mu      sync.Mutex
	values  map[string][]byte
	expires map[string]time.Time
}

var _ cache[[]byte] = (*expiringCache)(nil)

func newExpiringCache() *expiringCache {
	return &expiringCache{values: map[string][]byte{}, expires: map[string]time.Time{}}
}

func (c *expiringCache) GetWithTTL(_ context.Context, key string) ([]byte, time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.values[key]
	if !ok {
		return nil, 0, false
	}
	return v, max(time.Until(c.expires[key]), 0), true
}

func (c *expiringCache) Get(ctx context.Context, key string) ([]byte, bool) {
	v, _, ok := c.GetWithTTL(ctx, key)
	return v, ok
}

func (c *expiringCache) Set(_ context.Context, key string, v []byte, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.values[key] = v
	c.expires[key] = time.Now().Add(ttl)
}

func (c *expiringCache) Expire(_ context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expires[key] = time.Unix(0, 0)
	return nil
}

func (c *expiringCache) Delete(_ context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.values, key)
	delete(c.expires, key)
	return nil
}

// setExpired stores an entry which expired a while ago.
func (c *expiringCache) setExpired(key string, v []byte) {
	c.Set(context.Background(), key, v, -time.Hour)
}

// assertUntouched checks a stale entry was neither rewritten nor extended.
func (c *expiringCache) assertUntouched(t *testing.T, key string, v []byte) {
	t.Helper()
	got, ttl, ok := c.GetWithTTL(context.Background(), key)
	assert.True(t, ok)
	assert.Equal(t, v, got)
	assert.Zero(t, ttl)
}

// staleTestCases fetch each resource type through the controller with an
// upstream which fails with the given error.
func staleTestCases() map[string]struct {
	key    string
	expect func(*Mockgetter, error)
	get    func(context.Context, *Controller) ([]byte, time.Duration, error)
} {
	type testCase = struct {
		key    string
		expect func(*Mockgetter, error)
		get    func(context.Context, *Controller) ([]byte, time.Duration, error)
	}
	return map[string]testCase{
		"book": {
			key: BookKey(1),
			expect: func(g *Mockgetter, err error) {
				g.EXPECT().GetBook(gomock.Any(), int64(1), gomock.Any()).Return(nil, int64(0), int64(0), err)
			},
			get: func(ctx context.Context, c *Controller) ([]byte, time.Duration, error) { return c.GetBook(ctx, 1) },
		},
		"work": {
			key: WorkKey(1),
			expect: func(g *Mockgetter, err error) {
				g.EXPECT().GetWork(gomock.Any(), int64(1), gomock.Any()).Return(nil, int64(0), err)
			},
			get: func(ctx context.Context, c *Controller) ([]byte, time.Duration, error) { return c.GetWork(ctx, 1) },
		},
		"author": {
			key: AuthorKey(1),
			expect: func(g *Mockgetter, err error) {
				g.EXPECT().GetAuthor(gomock.Any(), int64(1)).Return(nil, err)
			},
			get: func(ctx context.Context, c *Controller) ([]byte, time.Duration, error) { return c.GetAuthor(ctx, 1) },
		},
		"series": {
			key: seriesKey(1),
			expect: func(g *Mockgetter, err error) {
				g.EXPECT().GetSeries(gomock.Any(), int64(1)).Return(nil, err)
			},
			get: func(ctx context.Context, c *Controller) ([]byte, time.Duration, error) { return c.GetSeries(ctx, 1) },
		},
	}
}

func newStaleTestController(t *testing.T) (*Controller, *Mockgetter, *expiringCache) {
	t.Helper()
	getter := NewMockgetter(gomock.NewController(t))
	cache := newExpiringCache()
	ctrl, err := NewController(cache, getter, nil, nil)
	require.NoError(t, err)
	return ctrl, getter, cache
}

// These tests are deliberately serial: extra parallel load makes the existing
// waitForDenorm race hang more often.
func TestServeStale(t *testing.T) {
	for name, tc := range staleTestCases() {
		t.Run(name, func(t *testing.T) {

			t.Run("expired copy", func(t *testing.T) {
				ctrl, getter, cache := newStaleTestController(t)
				cached := []byte(`{"ForeignId":1}`)
				cache.setExpired(tc.key, cached)
				tc.expect(getter, errForbidden)

				out, ttl, err := tc.get(t.Context(), ctrl)

				require.NoError(t, err)
				assert.Equal(t, cached, out)
				assert.Equal(t, _staleTTL, ttl)
				cache.assertUntouched(t, tc.key, cached)
			})

			t.Run("expired missing marker", func(t *testing.T) {
				ctrl, getter, cache := newStaleTestController(t)
				cache.setExpired(tc.key, _missing)
				tc.expect(getter, errForbidden)

				out, _, err := tc.get(t.Context(), ctrl)

				assert.ErrorIs(t, err, errForbidden)
				assert.Empty(t, out)
				cache.assertUntouched(t, tc.key, _missing)
			})

			t.Run("not found", func(t *testing.T) {
				ctrl, getter, cache := newStaleTestController(t)
				cache.setExpired(tc.key, []byte(`{"ForeignId":1}`))
				tc.expect(getter, errNotFound)

				out, _, err := tc.get(t.Context(), ctrl)

				assert.ErrorIs(t, err, errNotFound)
				assert.Empty(t, out)
				if name != "series" { // Series 404s were never cached.
					cached, ok := cache.Get(t.Context(), tc.key)
					assert.True(t, ok)
					assert.Equal(t, _missing, cached)
				}
			})
		})
	}
}

func TestStaleCacheControl(t *testing.T) {

	ctrl, getter, cache := newStaleTestController(t)
	cache.setExpired(WorkKey(1), []byte(`{"ForeignId":1}`))
	getter.EXPECT().GetWork(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, int64(0), errForbidden).Times(2)
	mux := NewMux(NewHandler(ctrl), NewMetrics())

	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/work/1", nil))
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "public, s-maxage=3600", w.Header().Get("Cache-Control"))

	// Without a copy the upstream status reaches the client.
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/work/2", nil))
	assert.Equal(t, http.StatusForbidden, w.Code)
}

func TestStaleCacheControlCombined(t *testing.T) {

	ctrl, getter, cache := newStaleTestController(t)
	cache.setExpired(BookKey(2), []byte(`{"ForeignId":1,"Authors":[{"ForeignId":3}],"Books":[{"ForeignId":2}]}`))
	cache.setExpired(AuthorKey(3), []byte(`{"ForeignId":3}`))
	cache.Set(t.Context(), BookKey(4), []byte(`{"ForeignId":5,"Authors":[{"ForeignId":3}],"Books":[{"ForeignId":4}]}`), 48*time.Hour)
	getter.EXPECT().GetBook(gomock.Any(), int64(2), gomock.Any()).Return(nil, int64(0), int64(0), errForbidden).AnyTimes()
	getter.EXPECT().GetAuthor(gomock.Any(), int64(3)).Return(nil, errForbidden).AnyTimes()
	mux := NewMux(NewHandler(ctrl), NewMetrics())

	// Neither a stale bulk book nor a stale author with a fresh edition should
	// be cached for long.
	for _, path := range []string{"/book/bulk?id=2&id=4", "/author/3?edition=4"} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		assert.Equal(t, "public, s-maxage=3600", w.Header().Get("Cache-Control"), path)
	}
}

func TestExpiredMissingIsNotData(t *testing.T) {

	t.Run("work", func(t *testing.T) {
		ctrl, getter, cache := newStaleTestController(t)
		cache.setExpired(WorkKey(1), _missing)
		fresh := []byte(`{"ForeignId":1}`)
		getter.EXPECT().GetWork(gomock.Any(), int64(1), gomock.Any()).Return(fresh, int64(0), nil)

		out, _, err := ctrl.GetWork(t.Context(), 1)

		require.NoError(t, err)
		assert.Equal(t, fresh, out)
	})

	t.Run("author", func(t *testing.T) {
		ctrl, getter, cache := newStaleTestController(t)
		cache.setExpired(AuthorKey(1), _missing)
		fresh := []byte(`{"ForeignId":1}`)
		getter.EXPECT().GetAuthor(gomock.Any(), int64(1)).Return(fresh, nil)
		getter.EXPECT().GetAuthorBooks(gomock.Any(), int64(1)).Return(func(func(int64, error) bool) {}).AnyTimes()
		go ctrl.Run(t.Context())

		out, _, err := ctrl.GetAuthor(t.Context(), 1)

		require.NoError(t, err)
		assert.Equal(t, fresh, out)
	})
}

// forbiddenBooks lists one work for an author but fails every book lookup.
type forbiddenBooks struct{}

func (forbiddenBooks) MakeRequest(_ context.Context, req *graphql.Request, resp *graphql.Response) error {
	if req.OpName != "GetAuthorWorks" {
		return errForbidden
	}
	return json.Unmarshal([]byte(`{"getWorksByContributor":{"edges":[{"node":{"bestBook":{"legacyId":5}}}]}}`), resp.Data)
}

func TestGetAuthorForbiddenBooks(t *testing.T) {

	cache := newExpiringCache()
	cached := []byte(`{"ForeignId":1,"KCA":"kca://author/1","Works":[{"ForeignId":10},{"ForeignId":20}]}`)
	cache.setExpired(AuthorKey(1), cached)

	getter := &GRGetter{cache: cache, gql: forbiddenBooks{}}

	_, err := getter.GetAuthor(t.Context(), 1)
	assert.ErrorIs(t, err, errForbidden)
	assert.NotErrorIs(t, err, errNotFound)

	ctrl, err := NewController(cache, getter, nil, nil)
	require.NoError(t, err)

	out, _, err := ctrl.GetAuthor(t.Context(), 1)
	require.NoError(t, err)
	assert.Equal(t, cached, out)
	cache.assertUntouched(t, AuthorKey(1), cached)
}

func TestAuthorRefreshKeepsWorks(t *testing.T) {

	ctrl, getter, cache := newStaleTestController(t)
	cache.setExpired(AuthorKey(1), []byte(`{"ForeignId":1,"Name":"old","Works":[{"ForeignId":10},{"ForeignId":20}]}`))
	getter.EXPECT().GetAuthor(gomock.Any(), int64(1)).Return([]byte(`{"ForeignId":1,"Name":"new","Works":[{"ForeignId":15}]}`), nil)
	getter.EXPECT().GetAuthorBooks(gomock.Any(), int64(1)).Return(func(func(int64, error) bool) {}).AnyTimes()

	go ctrl.Run(t.Context())

	_, _, err := ctrl.GetAuthor(t.Context(), 1)
	require.NoError(t, err)

	out, _, err := ctrl.GetAuthor(t.Context(), 1)
	require.NoError(t, err)
	var author AuthorResource
	require.NoError(t, json.Unmarshal(out, &author))
	assert.Equal(t, "new", author.Name)
	require.Len(t, author.Works, 3)
	assert.Equal(t, int64(10), author.Works[0].ForeignID)
	assert.Equal(t, int64(15), author.Works[1].ForeignID)
	assert.Equal(t, int64(20), author.Works[2].ForeignID)
}

func TestDenormalizeStale(t *testing.T) {

	t.Run("expired editions are still added", func(t *testing.T) {
		ctrl, getter, cache := newStaleTestController(t)
		cache.setExpired(BookKey(200), []byte(`{"ForeignId":1,"Books":[{"ForeignId":200}]}`))
		getter.EXPECT().GetWork(gomock.Any(), int64(1), gomock.Any()).Return([]byte(`{"ForeignId":1,"Books":[{"ForeignId":100}]}`), int64(0), nil)
		getter.EXPECT().GetBook(gomock.Any(), int64(200), gomock.Any()).Return(nil, int64(0), int64(0), errForbidden)

		require.NoError(t, ctrl.denormalizeEditions(t.Context(), 1, 200))

		out, ok := cache.Get(t.Context(), WorkKey(1))
		require.True(t, ok)
		var work workResource
		require.NoError(t, json.Unmarshal(out, &work))
		assert.Len(t, work.Books, 2)
	})

	t.Run("stale author is not extended", func(t *testing.T) {
		ctrl, getter, cache := newStaleTestController(t)
		cached := []byte(`{"ForeignId":1}`)
		cache.setExpired(AuthorKey(1), cached)
		getter.EXPECT().GetAuthor(gomock.Any(), int64(1)).Return(nil, errForbidden)

		require.NoError(t, ctrl.denormalizeWorks(t.Context(), 1, 10))

		cache.assertUntouched(t, AuthorKey(1), cached)
	})
}
