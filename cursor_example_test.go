package pgxcursor_test

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgx-contrib/pgxcursor"
)

func ExampleNew() {
	dsn := os.Getenv("PGX_DATABASE_URL")
	if dsn == "" {
		return
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		panic(err)
	}
	defer pool.Close()

	querier := pgxcursor.New(pool,
		pgxcursor.WithCapacity(100),
		pgxcursor.WithTxOptions(pgx.TxOptions{AccessMode: pgx.ReadOnly}),
		pgxcursor.WithCloseTimeout(3*time.Second),
	)

	rows, err := querier.Query(ctx, "SELECT * FROM users")
	if err != nil {
		panic(err)
	}
	defer rows.Close()

	type User struct {
		Name     string `db:"name"`
		Password string `db:"password"`
	}

	for rows.Next() {
		user, err := pgx.RowToStructByName[User](rows)
		if err != nil {
			panic(err)
		}

		fmt.Println(user.Name)
	}
}
