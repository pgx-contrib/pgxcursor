// Package pgxcursor provides a PostgreSQL server-side cursor iterator
// implementing [pgx.Rows] for [github.com/jackc/pgx/v5].
package pgxcursor

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

var (
	errNilQuerier   = errors.New("pgxcursor: nil querier")
	errNoCurrentRow = errors.New("pgxcursor: no current row")
)

// Queryable is the minimal transaction-starting interface required by [Querier]
// (satisfied by [*pgxpool.Pool], [*pgx.Conn], and [pgx.Tx]).
type Queryable interface {
	// Begin starts a transaction or pseudo nested transaction.
	Begin(ctx context.Context) (pgx.Tx, error)
}

type txBeginner interface {
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
}

// Querier executes queries via PostgreSQL server-side cursors.
type Querier struct {
	querier Queryable
	config  *config
}

// New creates a new [Querier] wrapping q and configured with opts.
func New(q Queryable, opts ...Option) *Querier {
	return &Querier{
		querier: q,
		config:  newConfig(opts...),
	}
}

func (c *Querier) cfg() *config {
	if c != nil && c.config != nil {
		return c.config
	}
	return defaultConfig
}

// Query declares a server-side cursor for query and returns a [pgx.Rows]
// iterator that fetches rows in batches.
func (c *Querier) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	if c == nil || c.querier == nil {
		return nil, errNilQuerier
	}
	if ctx == nil {
		ctx = context.Background()
	}

	cfg := c.cfg()
	name := fmt.Sprintf("c%x", uuid.New())

	var (
		tx  pgx.Tx
		err error
	)
	if cfg.txOptions != nil {
		if beginner, ok := c.querier.(txBeginner); ok {
			tx, err = beginner.BeginTx(ctx, *cfg.txOptions)
		} else {
			tx, err = c.querier.Begin(ctx)
		}
	} else {
		tx, err = c.querier.Begin(ctx)
	}
	if err != nil {
		return nil, err
	}

	declareSQL := buildDeclareSQL(name, query, cfg)
	if _, err := tx.Exec(ctx, declareSQL, args...); err != nil {
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.closeTimeout)
		defer cancel()
		_ = tx.Rollback(rbCtx)
		return nil, err
	}

	return &Rows{
		tx:           tx,
		ctx:          ctx,
		cap:          cfg.capacity,
		closeTimeout: cfg.closeTimeout,
		name:         name,
	}, nil
}

func buildDeclareSQL(name, query string, cfg *config) string {
	var b strings.Builder
	b.WriteString("DECLARE ")
	b.WriteString(pgx.Identifier{name}.Sanitize())
	if cfg.scroll != nil {
		if *cfg.scroll {
			b.WriteString(" SCROLL")
		} else {
			b.WriteString(" NO SCROLL")
		}
	}
	b.WriteString(" CURSOR")
	if cfg.hold {
		b.WriteString(" WITH HOLD")
	}
	b.WriteString(" FOR ")
	b.WriteString(query)
	return b.String()
}

var _ pgx.Rows = (*Rows)(nil)

// Rows is a [pgx.Rows] implementation backed by a PostgreSQL cursor.
type Rows struct {
	cap          int
	closeTimeout time.Duration
	err          error
	name         string
	tx           pgx.Tx
	rows         pgx.Rows
	ctx          context.Context
	closed       bool
}

// Err implements [pgx.Rows].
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

// Conn implements [pgx.Rows].
func (r *Rows) Conn() *pgx.Conn {
	if r == nil || r.tx == nil {
		return nil
	}
	return r.tx.Conn()
}

// Close implements [pgx.Rows].
func (r *Rows) Close() {
	if r == nil || r.closed {
		return
	}
	r.closed = true

	if r.rows != nil {
		r.close()
	}
	if r.tx != nil {
		base := r.ctx
		if base == nil {
			base = context.Background()
		}
		timeout := r.closeTimeout
		if timeout <= 0 {
			timeout = defaultCloseTimeout
		}
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(base), timeout)
		defer cancel()
		if err := r.tx.Rollback(rbCtx); err != nil && !errors.Is(err, pgx.ErrTxClosed) && r.err == nil {
			r.err = err
		}
	}
}

// FieldDescriptions implements [pgx.Rows].
func (r *Rows) FieldDescriptions() []pgconn.FieldDescription {
	if r != nil && r.rows != nil {
		return r.rows.FieldDescriptions()
	}
	return nil
}

// TypeMap implements [pgx.Rows].
func (r *Rows) TypeMap() *pgtype.Map {
	if r != nil && r.rows != nil {
		return r.rows.TypeMap()
	}
	return nil
}

// CommandTag implements [pgx.Rows].
func (r *Rows) CommandTag() pgconn.CommandTag {
	if r != nil && r.rows != nil {
		return r.rows.CommandTag()
	}
	return pgconn.CommandTag{}
}

// Next implements [pgx.Rows].
func (r *Rows) Next() bool {
	if r == nil || r.closed || r.err != nil {
		return false
	}

	if r.rows == nil {
		return r.next()
	}

	if !r.rows.Next() {
		r.close()
		if r.err != nil {
			return false
		}
		return r.next()
	}

	return true
}

// Scan implements [pgx.Rows].
func (r *Rows) Scan(dest ...any) error {
	if r == nil || r.rows == nil {
		return errNoCurrentRow
	}
	return r.rows.Scan(dest...)
}

// RawValues implements [pgx.Rows].
func (r *Rows) RawValues() [][]byte {
	if r != nil && r.rows != nil {
		return r.rows.RawValues()
	}
	return nil
}

// Values implements [pgx.Rows].
func (r *Rows) Values() ([]any, error) {
	if r == nil || r.rows == nil {
		return nil, errNoCurrentRow
	}
	return r.rows.Values()
}

func (r *Rows) next() bool {
	if r.tx == nil {
		return false
	}

	ident := pgx.Identifier{r.name}.Sanitize()
	var query string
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

func (r *Rows) close() {
	r.rows.Close()
	if err := r.rows.Err(); err != nil && r.err == nil {
		r.err = err
	}
	r.rows = nil
}
