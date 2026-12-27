# pgxcursor

[![CI](https://github.com/pgx-contrib/pgxcursor/actions/workflows/ci.yml/badge.svg)](https://github.com/pgx-contrib/pgxcursor/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/pgx-contrib/pgxcursor?include_prereleases)](https://github.com/pgx-contrib/pgxcursor/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/pgx-contrib/pgxcursor.svg)](https://pkg.go.dev/github.com/pgx-contrib/pgxcursor)
[![License](https://img.shields.io/github/license/pgx-contrib/pgxcursor)](./LICENSE)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![pgx](https://img.shields.io/badge/pgx-v5-blue)](https://github.com/jackc/pgx)

cursor-based row iterator for [pgx v5](https://github.com/jackc/pgx).

## Features

- Drop-in `pgx.Rows` implementation — works with `pgx.RowToStructByName` and friends
- Configurable batch size via `WithCapacity` (`FETCH N`) or single-row (`FETCH NEXT`)
- Automatic transaction management — cursor lifecycle is handled internally
- Works with `*pgxpool.Pool`, `*pgx.Conn`, or any `pgx.Tx`

## Installation

```bash
go get github.com/pgx-contrib/pgxcursor
```

## Usage

```go
package main

import (
    "context"
    "fmt"

    "github.com/jackc/pgx/v5"
    "github.com/jackc/pgx/v5/pgxpool"
    "github.com/pgx-contrib/pgxcursor"
)

type User struct {
    ID   int    `db:"id"`
    Name string `db:"name"`
}

func main() {
    pool, err := pgxpool.New(context.Background(), "postgres://localhost/mydb")
    if err != nil {
        panic(err)
    }
    defer pool.Close()

    querier := pgxcursor.New(pool,
        pgxcursor.WithCapacity(100), // fetch 100 rows per round-trip
        pgxcursor.WithTxOptions(pgx.TxOptions{AccessMode: pgx.ReadOnly}),
    )

    rows, err := querier.Query(context.Background(), "SELECT id, name FROM users ORDER BY id")
    if err != nil {
        panic(err)
    }
    defer rows.Close()

    for rows.Next() {
        user, err := pgx.RowToStructByName[User](rows)
        if err != nil {
            panic(err)
        }
        fmt.Println(user.Name)
    }

    if err := rows.Err(); err != nil {
        panic(err)
    }
}
```

### Options

- `pgxcursor.WithCapacity(n int)` — maximum rows fetched per round-trip (`FETCH N`). Defaults to `0` (`FETCH NEXT`); negative values are treated as `0`.
- `pgxcursor.WithTxOptions(txOpts pgx.TxOptions)` — passed to `BeginTx` when the underlying `Queryable` implements it.
- `pgxcursor.WithCloseTimeout(d time.Duration)` — timeout applied when rolling back the cursor transaction in `Rows.Close` (default `5s`; non-positive values are ignored).
- `pgxcursor.WithHold(enabled bool)` — declares the cursor `WITH HOLD` (default `false`).
- `pgxcursor.WithScroll(enabled bool)` — declares the cursor `SCROLL` (`true`) or `NO SCROLL` (`false`). When unset, the clause is omitted.

## Capacity strategy

| `WithCapacity(n)` | SQL issued per batch     | Best for                                |
| ----------------- | ------------------------ | --------------------------------------- |
| `<= 0` (default)  | `FETCH NEXT FROM cursor` | Low-memory, one row at a time           |
| `N > 0`           | `FETCH N FROM cursor`    | Throughput — tune N to your working set |

## Development

### DevContainer

Open in VS Code with the Dev Containers extension. The environment provides Go,
PostgreSQL 18, and Nix automatically.

```
PGX_DATABASE_URL=postgres://vscode@postgres:5432/pgxcursor?sslmode=disable
```

### Nix

```bash
nix develop          # enter shell with Go
go tool ginkgo run -r
```

### Run tests

```bash
# Unit tests only (no database required)
go tool ginkgo run -r

# With integration tests
export PGX_DATABASE_URL="postgres://localhost/pgxcursor?sslmode=disable"
go tool ginkgo run -r
```

## License

[MIT](./LICENSE).
