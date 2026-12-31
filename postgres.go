package platform

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const closeTimeout = 500 * time.Millisecond

// ErrUnavailable marks the error of a store that does not answer, so that trying again later makes sense. PostgreSQL is
// recognised without it. For every other store, such as MongoDB, the caller has to wrap the error itself.
var ErrUnavailable = errors.New("store unavailable")

// OpenDatabase does not connect: a service must start while its database is away, and report it in /readyz.
func OpenDatabase(cfg *Config) (db *pgxpool.Pool, closeDB func(), err error) {
	db, err = pgxpool.NewWithConfig(context.Background(), cfg.Database)
	return db, func() {
		done := make(chan struct{})
		go func() {
			defer close(done)
			db.Close()
		}()
		select {
		case <-done:
		case <-time.After(closeTimeout): // Close can wait 15 seconds for a server that does not answer
		}
	}, err
}

// ErrorText is what logs and dead letters may say about err. It hides the values that these errors quote:
//   - PostgreSQL in class 22 and in a RAISE of a trigger (P0), and pgx when a value does not fit the type on the other side
//   - strconv, which quotes its input
//   - *url.Error, from url.Parse and the HTTP client, which quotes the URL. Its reason stays, and that can have the host,
//     the scheme, the method, the name of a header, or a broken part of the head of the answer that the other server sent:
//     status code, header line, Location, Content-Length, Transfer-Encoding
//
// Text that is wrapped around one of them is dropped too. Every other error is returned as it is, so a handler must not
// return one that quotes a value, for example of encoding/json or time.Parse, or its own with the input in it. The same
// goes for the source of a CopyFrom: the server returns the text of its error, whatever the type was.
func ErrorText(err error) string {
	const cannotEncode = "pgx cannot encode a value for its PostgreSQL type"
	var pg *pgconn.PgError
	var scan pgx.ScanArgError
	var number *strconv.NumError
	var address *url.Error
	switch text := err.Error(); {
	case errors.As(err, &pg):
		if strings.HasPrefix(pg.Code, "22") || strings.HasPrefix(pg.Code, "P0") {
			return fmt.Sprintf("PostgreSQL refused a value (SQLSTATE %s)", pg.Code)
		}
		if strings.Contains(pg.Message, "unable to encode") { // in a COPY pgx sends its text to the server, which returns it
			return cannotEncode
		}
		return pg.Error()
	case errors.As(err, &scan):
		return fmt.Sprintf("column %d (%s) does not fit its Go variable", scan.ColumnIndex, scan.FieldName)
	case strings.Contains(text, "unable to encode"), strings.Contains(text, "failed to encode"): // pgx has no type for it
		return cannotEncode
	case errors.As(err, &address):
		if address.Op == "parse" { // the error inside quotes a part of the URL
			return "a URL is not valid"
		}
		return ErrorText(address.Err)
	case errors.As(err, &number):
		return number.Err.Error()
	default:
		return text
	}
}

// isUnavailable is true when a store did not answer, so that trying again later makes sense.
func isUnavailable(err error) bool {
	var connect *pgconn.ConnectError
	var network net.Error
	return errors.Is(err, ErrUnavailable) || errors.As(err, &connect) || errors.As(err, &network) && !isBadURL(err) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded)
}

// isBadURL is true for an error of url.Parse. Its type is a net.Error, like that of the HTTP client. A URL without a scheme or
// a host is not recognised: url.Parse takes it, and the HTTP client has no type for that error.
func isBadURL(err error) bool {
	var address *url.Error
	return errors.As(err, &address) && (address.Op == "parse" || isBadURL(address.Err))
}

// BlamesData tells errors that the data causes from every other error of PostgreSQL. A missing table or right is not the
// fault of the data.
func BlamesData(pg *pgconn.PgError) bool {
	switch pg.Code[:min(2, len(pg.Code))] {
	case "21", // the same row twice in one upsert
		"22", // a value that does not fit
		"23", // a violated constraint
		"44", // a row that a view refuses
		"54", // too long for an index or a tsvector
		"P0": // RAISE in a trigger or function
		return true
	}
	return false
}
