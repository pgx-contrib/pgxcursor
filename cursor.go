package pgxcursor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

const rollbackTimeout = 5 * time.Second

var (
	errNilQuerier   = errors.New("pgxcursor: nil querier")
	errNoCurrentRow = errors.New("pgxcursor: no current row")
)

// Queryable is the interface that wraps the Query method.
type Queryable interface {
	// Begin starts a pseudo nested transaction.
	Begin(ctx context.Context) (pgx.Tx, error)
	// Exec executes a query that doesn't return rows.
	Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error)
	// Query executes a query that returns rows.
	Query(ctx context.Context, query string, args ...any) (pgx.Rows, error)
}

// Querier represents a PostgreSQL cursor querier.
type Querier struct {
	// Capacity is the maximum number of rows to fetch for each iteration.
	Capacity int
	// Querier is the interface that wraps the Query method.
	Querier Queryable
}

// Query executes a query that returns rows.
func (c *Querier) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	if c == nil || c.Querier == nil {
		return nil, errNilQuerier
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// predefined cursor name
	name := fmt.Sprintf("c%x", uuid.New())

	// begin a transaction
	tx, err := c.Querier.Begin(ctx)
	if err != nil {
		return nil, err
	}

	declareSQL := fmt.Sprintf("DECLARE %s CURSOR FOR %s", pgx.Identifier{name}.Sanitize(), query)
	// declare the cursor
	if _, err := tx.Exec(ctx, declareSQL, args...); err != nil {
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()
		// rollback the transaction
		_ = tx.Rollback(rbCtx)
		// return the error
		return nil, err
	}

	// prepare the cursor
	cursor := &Rows{
		tx:   tx,
		ctx:  ctx,
		cap:  c.Capacity,
		name: name,
	}

	return cursor, nil
}

var _ pgx.Rows = (*Rows)(nil)

// Rows is a wrapper around pgx.Rows.
type Rows struct {
	cap    int
	err    error
	name   string
	tx     pgx.Tx
	rows   pgx.Rows
	ctx    context.Context
	closed bool
}

// Err implements pgx.Rows.
func (r *Rows) Err() error {
	if r == nil {
		return nil
	}
	if r.rows != nil {
		if err := r.rows.Err(); err != nil {
			return err
		}
	}
	return r.err
}

// Conn implements pgx.Rows.
func (r *Rows) Conn() *pgx.Conn {
	if r == nil || r.tx == nil {
		return nil
	}
	return r.tx.Conn()
}

// Close implements pgx.Rows.
func (r *Rows) Close() {
	if r == nil || r.closed {
		return
	}
	r.closed = true

	if r.rows != nil {
		// close the rows
		r.close()
	}
	if r.tx != nil {
		base := r.ctx
		if base == nil {
			base = context.Background()
		}
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(base), rollbackTimeout)
		defer cancel()
		// rollback the transaction, preserving any prior error
		if err := r.tx.Rollback(rbCtx); err != nil && !errors.Is(err, pgx.ErrTxClosed) && r.err == nil {
			r.err = err
		}
	}
}

// FieldDescriptions implements pgx.Rows.
func (r *Rows) FieldDescriptions() []pgconn.FieldDescription {
	if r != nil && r.rows != nil {
		return r.rows.FieldDescriptions()
	}
	return nil
}

// TypeMap implements pgx.Rows.
func (r *Rows) TypeMap() *pgtype.Map {
	if r != nil && r.rows != nil {
		return r.rows.TypeMap()
	}
	return nil
}

// CommandTag implements pgx.Rows.
func (r *Rows) CommandTag() pgconn.CommandTag {
	if r != nil && r.rows != nil {
		return r.rows.CommandTag()
	}
	return pgconn.CommandTag{}
}

// Next implements pgx.Rows.
func (r *Rows) Next() bool {
	if r == nil || r.closed || r.err != nil {
		return false
	}

	if r.rows == nil {
		// move the cursor
		return r.next()
	}

	if !r.rows.Next() {
		// close the rows and capture any error
		r.close()
		if r.err != nil {
			return false
		}
		// move to the next batch
		return r.next()
	}

	return true
}

// Scan implements pgx.Rows.
func (r *Rows) Scan(dest ...any) error {
	if r == nil || r.rows == nil {
		return errNoCurrentRow
	}
	return r.rows.Scan(dest...)
}

// RawValues implements pgx.Rows.
func (r *Rows) RawValues() [][]byte {
	if r != nil && r.rows != nil {
		return r.rows.RawValues()
	}
	return nil
}

// Values implements pgx.Rows.
func (r *Rows) Values() ([]any, error) {
	if r == nil || r.rows == nil {
		return nil, errNoCurrentRow
	}
	return r.rows.Values()
}

// next fetches the next batch of rows from the cursor.
func (r *Rows) next() bool {
	if r.tx == nil {
		return false
	}

	ident := pgx.Identifier{r.name}.Sanitize()
	var query string
	// prepare the query
	if r.cap > 0 {
		query = fmt.Sprintf("FETCH %d FROM %s", r.cap, ident)
	} else {
		query = fmt.Sprintf("FETCH NEXT FROM %s", ident)
	}

	if r.rows, r.err = r.tx.Query(r.ctx, query); r.err != nil {
		return false
	}

	return r.rows.Next()
}

// close closes the current batch rows and records any error.
func (r *Rows) close() {
	// close the rows
	r.rows.Close()
	// preserve first error
	if err := r.rows.Err(); err != nil && r.err == nil {
		r.err = err
	}
	// reset the rows
	r.rows = nil
}
