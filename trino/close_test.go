package trino

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// methodRequests returns the number of requests fc received with method.
func methodRequests(fc *fakeCoordinator, method string) int {
	n := 0
	for _, r := range fc.capturedRequests() {
		if r.method == method {
			n++
		}
	}
	return n
}

// holdPage keeps the server from answering page index until the driver gives
// up on the request or the test ends.
func holdPage(t *testing.T, fc *fakeCoordinator, index int) {
	t.Helper()
	release := make(chan struct{})
	// Runs before the server is closed, which waits for the handler.
	t.Cleanup(func() { close(release) })
	fc.onPage(func(i int, r *http.Request) {
		if i != index {
			return
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	})
}

// delayPage answers page index only after the grace period of Close is over.
func delayPage(fc *fakeCoordinator, index int) {
	fc.onPage(func(i int, r *http.Request) {
		if i == index {
			time.Sleep(3 * cancelGracePeriod)
		}
	})
}

// stallDeletes keeps the server from answering a cancel until the driver gives
// up on it or the test ends.
func stallDeletes(t *testing.T, fc *fakeCoordinator) {
	t.Helper()
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	fc.onRequest(func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != http.MethodDelete {
			return false
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
		return true
	})
}

// Closing rows of a query that is still running cancels it at the first page
// without rows, rather than waiting for the next rows.
func TestQueryRowDoesNotWaitForTheNextRows(t *testing.T) {
	t.Parallel()
	fc := newFakeCoordinator(t)
	fc.respond(statementPage(), resultPage([][]any{{1}}), resultPage(nil).withState("RUNNING"), finalPage())
	holdPage(t, fc, 3)
	db := fc.open(t, "")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var value int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT 1").Scan(&value))
	assert.Equal(t, 1, value)
	assert.Equal(t, 1, methodRequests(fc, http.MethodDelete))
}

// A page without rows does not get the query cancelled when the query may be
// about to end, or may be writing.
func TestQueryRowReadsPastAPageWithoutRows(t *testing.T) {
	t.Parallel()
	running := resultPage(nil).withState("RUNNING")
	update := pageOf(&queryResponse{ID: fakeQueryID, UpdateType: "INSERT", Stats: stmtStats{State: "RUNNING"}})
	for name, empty := range map[string][]page{
		"finishing":              {resultPage(nil).withState("FINISHING")},
		"finishing after a wait": {running, resultPage(nil).withState("FINISHING")},
		"no state":               {resultPage(nil)},
		"update statement":       {update},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fc := newFakeCoordinator(t)
			pages := append([]page{statementPage(), resultPage([][]any{{1}})}, empty...)
			fc.respond(append(pages, finalPage())...)
			delayPage(fc, len(pages))
			db := fc.open(t, "")

			var value int
			require.NoError(t, db.QueryRow("SELECT 1").Scan(&value))
			assert.Zero(t, methodRequests(fc, http.MethodDelete))
		})
	}
}

// A query that has just ended can still report that it is running, so the end
// that follows at once spares it a cancel.
func TestQueryRowDoesNotCancelAQueryThatEndsAtOnce(t *testing.T) {
	t.Parallel()
	fc := newFakeCoordinator(t)
	fc.respond(statementPage(), resultPage([][]any{{1}}), resultPage(nil).withState("RUNNING"), finalPage())
	db := fc.open(t, "")

	var value int
	require.NoError(t, db.QueryRow("SELECT 1").Scan(&value))
	assert.Zero(t, methodRequests(fc, http.MethodDelete))
}

// The caller has its row when Close cancels a running query, so a server that
// fails the cancel does not fail the call.
func TestQueryRowIgnoresAFailedCancelOfARunningQuery(t *testing.T) {
	t.Parallel()
	fc := newFakeCoordinator(t)
	fc.respond(statementPage(), resultPage([][]any{{1}}), resultPage(nil).withState("RUNNING"), finalPage())
	holdPage(t, fc, 3)
	fc.onRequest(func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != http.MethodDelete {
			return false
		}
		w.WriteHeader(http.StatusInternalServerError)
		return true
	})
	db := fc.open(t, "")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var value int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT 1").Scan(&value))
	assert.Equal(t, 1, methodRequests(fc, http.MethodDelete))
}

// Inside a transaction a cancel aborts the transaction, so a running query is
// read past its pages without rows.
func TestTransactionQueryRowReadsPastARunningPageWithoutRows(t *testing.T) {
	t.Parallel()
	fc := newTransactionCoordinator(t, "")
	fc.respond(statementPage(), resultPage([][]any{{1}}), resultPage(nil).withState("RUNNING"), finalPage())
	delayPage(fc, 3)
	db := fc.open(t, "")
	tx, err := db.Begin()
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	var value int
	require.NoError(t, tx.QueryRow("SELECT 1").Scan(&value))
	assert.Zero(t, methodRequests(fc, http.MethodDelete))
}

// A transaction passed with the statement is as much aborted by a cancel as
// one the connection began.
func TestQueryRowInAPassedTransactionReadsPastARunningPage(t *testing.T) {
	t.Parallel()
	fc := newFakeCoordinator(t)
	fc.respond(statementPage(), resultPage([][]any{{1}}), resultPage(nil).withState("RUNNING"), finalPage())
	delayPage(fc, 3)
	db := fc.open(t, "")

	var value int
	require.NoError(t, db.QueryRow("SELECT 1", sql.Named(trinoTransactionHeader, "txn-9")).Scan(&value))
	assert.Zero(t, methodRequests(fc, http.MethodDelete))
}

// closeAfterContextEnds reads the first row, ends the context, and closes the
// rows. It uses the driver's own interfaces, because database/sql also closes
// rows when their context ends, and only one of the two calls gets the error.
func closeAfterContextEnds(t *testing.T, fc *fakeCoordinator, inTransaction bool) error {
	t.Helper()
	conn, err := (&Driver{}).Open(fc.url())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	if inTransaction {
		tx, err := conn.(driver.ConnBeginTx).BeginTx(t.Context(), driver.TxOptions{})
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
	}
	stmt, err := conn.(driver.ConnPrepareContext).PrepareContext(t.Context(), "SELECT 1")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rows, err := stmt.(driver.StmtQueryContext).QueryContext(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, rows.Next(make([]driver.Value, 1)))
	cancel()
	return rows.Close()
}

// A context that ends while Close waits for a page leaves the query running on
// the server, so Close cancels it and reports the context's error.
func TestRowsCloseCancelsTheQueryWhenTheContextEnds(t *testing.T) {
	t.Parallel()
	fc := newFakeCoordinator(t)
	fc.respond(statementPage(), resultPage([][]any{{1}}), finalPage())
	holdPage(t, fc, 2)

	assert.ErrorIs(t, closeAfterContextEnds(t, fc, false), context.Canceled)
	assert.Equal(t, 1, methodRequests(fc, http.MethodDelete))
}

// Close does not wait long for a server that does not answer the cancel of a
// query whose context has ended.
func TestRowsCloseGivesUpOnAStalledCancel(t *testing.T) {
	t.Parallel()
	fc := newFakeCoordinator(t)
	fc.respond(statementPage(), resultPage([][]any{{1}}), finalPage())
	holdPage(t, fc, 2)
	stallDeletes(t, fc)

	start := time.Now()
	assert.ErrorIs(t, closeAfterContextEnds(t, fc, false), context.Canceled)
	assert.Less(t, time.Since(start), 5*abandonedCancelTimeout)
	assert.Equal(t, 1, methodRequests(fc, http.MethodDelete))
}

// The same limit applies to the cancel of a query that is still running.
func TestQueryRowGivesUpOnAStalledCancel(t *testing.T) {
	t.Parallel()
	fc := newFakeCoordinator(t)
	fc.respond(statementPage(), resultPage([][]any{{1}}), resultPage(nil).withState("RUNNING"), finalPage())
	holdPage(t, fc, 3)
	stallDeletes(t, fc)
	db := fc.open(t, "")

	var value int
	start := time.Now()
	require.NoError(t, db.QueryRow("SELECT 1").Scan(&value))
	assert.Less(t, time.Since(start), 5*abandonedCancelTimeout)
	assert.Equal(t, 1, methodRequests(fc, http.MethodDelete))
}

// Inside a transaction, a context that ends during Close leaves the query
// running, as a cancel would abort the transaction.
func TestTransactionRowsCloseSendsNoCancelWhenTheContextEnds(t *testing.T) {
	t.Parallel()
	fc := newTransactionCoordinator(t, "")
	fc.respond(statementPage(), resultPage([][]any{{1}}), finalPage())
	holdPage(t, fc, 2)

	assert.ErrorIs(t, closeAfterContextEnds(t, fc, true), context.Canceled)
	assert.Zero(t, methodRequests(fc, http.MethodDelete))
}

// A page that cannot be fetched during Close leaves the query running on the
// server, so Close cancels it, unless that would abort a transaction.
func TestRowsCloseAfterTheConnectionDrops(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		args    []any
		deletes int
	}{
		"autocommit":  {deletes: 1},
		"transaction": {args: []any{sql.Named(trinoTransactionHeader, "txn-9")}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fc := newFakeCoordinator(t)
			fc.respond(statementPage(), resultPage([][]any{{1}}), finalPage())
			fc.onRequest(func(w http.ResponseWriter, r *http.Request) bool {
				if r.Method != http.MethodGet || r.URL.Path != "/v1/statement/"+fakeQueryID+"/2" {
					return false
				}
				closeConnection(t, w)
				return true
			})
			db := fc.open(t, "?request_retry_max_attempts=2")

			rows, err := db.Query("SELECT 1", test.args...)
			require.NoError(t, err)
			require.True(t, rows.Next())
			assert.ErrorContains(t, rows.Close(), "EOF")
			assert.Equal(t, test.deletes, methodRequests(fc, http.MethodDelete))
		})
	}
}
