package trino

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRowsDecoderProducesTheDocumentedTypes decodes a row holding a value of
// every kind, and a row of NULLs, into the Go types the README documents.
func TestRowsDecoderProducesTheDocumentedTypes(t *testing.T) {
	t.Parallel()
	tokyo, err := time.LoadLocation("Asia/Tokyo")
	require.NoError(t, err)
	pointType := rowType(namedField("x", scalarType("integer")), namedField("", scalarType("varbinary")))
	columns := []struct {
		column queryColumn
		value  string
		want   any
	}{
		{column: column("boolean", scalarType("boolean")), value: `true`, want: true},
		{column: column("tinyint", scalarType("tinyint")), value: `-128`, want: int64(-128)},
		{column: column("smallint", scalarType("smallint")), value: `32767`, want: int64(32767)},
		{column: column("integer", scalarType("integer")), value: `42`, want: int64(42)},
		{column: column("bigint", scalarType("bigint")), value: `9223372036854775807`, want: int64(9223372036854775807)},
		{column: column("real", scalarType("real")), value: `1.5`, want: 1.5},
		{column: column("double", scalarType("double")), value: `"-Infinity"`, want: math.Inf(-1)},
		{column: column("decimal(38,2)", scalarType("decimal")), value: `"123456789012345678901234567890.12"`, want: "123456789012345678901234567890.12"},
		{column: column("varchar", scalarType("varchar")), value: `"a\"b"`, want: `a"b`},
		{column: column("json", scalarType("json")), value: `"{\"a\":1}"`, want: `{"a":1}`},
		{column: column("uuid", scalarType("uuid")), value: `"12151fd2-7586-11e9-8f9e-2a86e4085a59"`, want: "12151fd2-7586-11e9-8f9e-2a86e4085a59"},
		{column: column("interval day to second", scalarType("interval day to second")), value: `"2 00:00:00.000"`, want: "2 00:00:00.000"},
		{column: column("varbinary", scalarType("varbinary")), value: `"AAE="`, want: []byte{0, 1}},
		{column: column("HyperLogLog", scalarType("HyperLogLog")), value: `"AAI="`, want: []byte{0, 2}},
		{column: column("date", scalarType("date")), value: `"2017-07-10"`, want: time.Date(2017, 7, 10, 0, 0, 0, 0, tokyo)},
		{column: column("timestamp(3)", scalarType("timestamp")), value: `"2017-07-10 01:02:03.000"`, want: time.Date(2017, 7, 10, 1, 2, 3, 0, tokyo)},
		{column: column("timestamp(3) with time zone", scalarType("timestamp with time zone")), value: `"2017-07-10 01:02:03.000 UTC"`, want: time.Date(2017, 7, 10, 1, 2, 3, 0, time.UTC)},
		{column: column("BingTile", scalarType("BingTile")), value: `{"x":1,"y":2,"zoom":3}`, want: map[string]any{"x": 1.0, "y": 2.0, "zoom": 3.0}},
		{
			column: column("array(row(x integer, varbinary))", arrayType(pointType)),
			value:  `[[1, "AAE="], null, [null, null]]`,
			want: []any{
				Row{names: []string{"x", "field1"}, values: []any{int64(1), []byte{0, 1}}, Valid: true},
				nil,
				Row{names: []string{"x", "field1"}, values: []any{nil, nil}, Valid: true},
			},
		},
		{
			column: column("map(varchar,array(timestamp(3)))", mapType(scalarType("varchar"), arrayType(scalarType("timestamp")))),
			value:  `{"a": ["2017-07-10 01:02:03.000", null], "b": null, "c": []}`,
			want: map[string]any{
				"a": []any{time.Date(2017, 7, 10, 1, 2, 3, 0, tokyo), nil},
				"b": nil,
				"c": []any{},
			},
		},
	}
	queryColumns := make([]queryColumn, len(columns))
	values, nulls := "[", "["
	for i, c := range columns {
		queryColumns[i] = c.column
		queryColumns[i].Name = c.column.Type
		if i > 0 {
			values, nulls = values+",", nulls+","
		}
		values, nulls = values+c.value, nulls+"null"
	}

	rows, err := decodeTestRows(t, queryColumns, tokyo, "["+values+"],"+nulls+"]]")

	require.NoError(t, err)
	require.Len(t, rows, 2)
	for i, c := range columns {
		assert.Equal(t, c.want, rows[0][i], "column %s", c.column.Type)
		assert.Nil(t, rows[1][i], "NULL in column %s", c.column.Type)
	}
}

func TestRowsDecoderNamesTheColumnOfAnError(t *testing.T) {
	t.Parallel()
	columns := []queryColumn{
		{Name: "id", Type: "bigint", TypeSignature: scalarType("bigint")},
		{Name: "tags", Type: "array(varchar)", TypeSignature: arrayType(scalarType("varchar"))},
	}
	cases := []struct {
		name    string
		page    string
		wantErr string
	}{
		{name: "too few values", page: `[[1, []], [2]]`, wantErr: `row 1: no value for column "tags"`},
		{name: "too many values", page: `[[1, [], 3]]`, wantErr: "row 0: more values than the 2 columns"},
		{name: "wrong kind", page: `[["1", []]]`, wantErr: `row 0: column "id": expected an integer, got a string`},
		{name: "wrong kind of element", page: `[[1, ["a", 2]]]`, wantErr: `row 0: column "tags": element 1: expected a string, got a number`},
		{name: "row not an array", page: `[{"id": 1}]`, wantErr: "row 0: expected an array of column values, got an object"},
		{name: "not an array of rows", page: `{}`, wantErr: "expected an array of rows, got an object"},
		{name: "trailing data", page: `[] []`, wantErr: "unexpected data after the rows"},
		{name: "truncated", page: `[[1, [`, wantErr: "unexpected EOF"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := decodeTestRows(t, columns, time.UTC, tc.page)

			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// TestRowsDecoderToleratesAWrongRowCount decodes the same rows with no row
// count, the right one, and counts that are too low or too high, since the
// count only sizes the allocation of the values.
func TestRowsDecoderToleratesAWrongRowCount(t *testing.T) {
	t.Parallel()
	decoder, err := newRowsDecoder([]queryColumn{
		{Name: "id", Type: "bigint", TypeSignature: scalarType("bigint")},
		{Name: "name", Type: "varchar", TypeSignature: scalarType("varchar")},
	}, time.UTC)
	require.NoError(t, err)
	want := []queryData{{int64(1), "a"}, {int64(2), "b"}, {int64(3), nil}}

	for _, expectedRows := range []int{0, 1, 2, 3, 4, 1_000_000} {
		t.Run(fmt.Sprint(expectedRows), func(t *testing.T) {
			rows, err := decoder.decodeRows([]byte(`[[1, "a"], [2, "b"], [3, null]]`), expectedRows)

			require.NoError(t, err)
			require.Equal(t, want, rows)
			rows[0] = append(rows[0], "appended")
			assert.Equal(t, want[1], rows[1], "an append to a row must not overwrite the next one")
		})
	}
}

// TestParseTimeReadsSignedYears parses dates and timestamps with years
// outside 0000-9999, which Trino writes with a sign that must not be taken
// for an offset.
func TestParseTimeReadsSignedYears(t *testing.T) {
	t.Parallel()
	tokyo, err := time.LoadLocation("Asia/Tokyo")
	require.NoError(t, err)
	paris, err := time.LoadLocation("Europe/Paris")
	require.NoError(t, err)
	cases := []struct {
		value string
		want  time.Time
	}{
		{value: "0000-01-01", want: time.Date(0, 1, 1, 0, 0, 0, 0, tokyo)},
		{value: "-0001-01-01", want: time.Date(-1, 1, 1, 0, 0, 0, 0, tokyo)},
		{value: "-0004-02-29", want: time.Date(-4, 2, 29, 0, 0, 0, 0, tokyo)},
		{value: "+10000-01-01", want: time.Date(10000, 1, 1, 0, 0, 0, 0, tokyo)},
		{value: "-0001-01-01 00:00:00", want: time.Date(-1, 1, 1, 0, 0, 0, 0, tokyo)},
		{value: "+10000-01-01 00:00:00.000000", want: time.Date(10000, 1, 1, 0, 0, 0, 0, tokyo)},
		{value: "-0001-01-01 00:00:00 UTC", want: time.Date(-1, 1, 1, 0, 0, 0, 0, time.UTC)},
		{value: "+10000-01-01 00:00:00.000000 UTC", want: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)},
		{value: "-0001-01-01 00:00:00 +05:30", want: time.Date(-1, 1, 1, 0, 0, 0, 0, time.FixedZone("", 5*3600+30*60))},
		{value: "-0001-01-01 00:00:00-04:00", want: time.Date(-1, 1, 1, 0, 0, 0, 0, time.FixedZone("", -4*3600))},
		{value: "-12345-06-07 01:02:03.123456789012 Europe/Paris", want: time.Date(-12345, 6, 7, 1, 2, 3, 123456789, paris)},
	}

	for _, tc := range cases {
		t.Run(tc.value, func(t *testing.T) {
			got, err := parseTime(tc.value, tokyo)

			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestParseFastTimeMatchesTimeParse(t *testing.T) {
	t.Parallel()
	warsaw, err := time.LoadLocation("Europe/Warsaw")
	require.NoError(t, err)
	newYork, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	locations := []*time.Location{time.UTC, warsaw, newYork, time.FixedZone("", 5*3600+30*60)}

	valid := []struct {
		input  string
		layout string
	}{
		{"0000-01-01", "2006-01-02"},
		{"1992-01-01", "2006-01-02"},
		{"2000-02-29", "2006-01-02"},
		{"2024-02-29", "2006-01-02"},
		{"9999-12-31", "2006-01-02"},
		{"00:00:00", "15:04:05"},
		{"12:34:56.7", "15:04:05.999999999"},
		{"12:34:56.789", "15:04:05.999999999"},
		{"23:59:59.123456789", "15:04:05.999999999"},
		{"23:59:59.123456789012", "15:04:05.999999999"},
		{"2026-10-07 12:34:56", "2006-01-02 15:04:05"},
		{"2026-10-07 12:34:56.789", "2006-01-02 15:04:05.999999999"},
		{"2026-10-07 12:34:56.123456789012", "2006-01-02 15:04:05.999999999"},
		{"2024-03-31 02:30:00", "2006-01-02 15:04:05"}, // Warsaw DST gap
		{"2024-10-27 02:30:00", "2006-01-02 15:04:05"}, // Warsaw DST fold
	}
	for _, loc := range locations {
		for _, tc := range valid {
			want, err := time.ParseInLocation(tc.layout, tc.input, loc)
			require.NoError(t, err, "%s in %s", tc.input, loc)
			got, ok := parseFastTime(tc.input, loc)
			require.True(t, ok, "expected fast path for %q in %s", tc.input, loc)
			assert.Equal(t, want, got, "%s in %s", tc.input, loc)
		}
	}

	withZones := []struct {
		input string
		want  time.Time
	}{
		{"2026-10-07 12:34:56.789 UTC", time.Date(2026, 10, 7, 12, 34, 56, 789_000_000, time.UTC)},
		{"2026-10-07 12:34:56 +03:00", time.Date(2026, 10, 7, 12, 34, 56, 0, time.FixedZone("", 3*3600))},
		{"2026-10-07 12:34:56.5-07:30", time.Date(2026, 10, 7, 12, 34, 56, 500_000_000, time.FixedZone("", -(7*3600+30*60)))},
		{"12:34:56.000+00:00", time.Date(0, 1, 1, 12, 34, 56, 0, time.FixedZone("", 0))},
	}
	for _, tc := range withZones {
		got, ok := parseFastTime(tc.input, warsaw)
		require.True(t, ok, "expected fast path for %q", tc.input)
		assert.Equal(t, tc.want, got, tc.input)
	}

	invalid := []string{
		"",
		"2023-02-29",
		"1900-02-29",
		"2024-00-10",
		"2024-13-10",
		"2024-04-31",
		"24:00:00",
		"12:60:00",
		"12:00:60",
		"12:00:00.",
		"12:00:00.123abc",
		"2024-01-01T00:00:00",
		"2024-01-01 00:00:00 ",
		"2024-01-01 00:00:00 +25:00",
		"2024-01-01 00:00:00 +00:99",
		"2024-01-01 00:00:00 +01:00 extra",
	}
	for _, input := range invalid {
		_, ok := parseFastTime(input, time.UTC)
		assert.False(t, ok, "expected fast path to reject %q", input)
		_, err := parseTime(input, time.UTC)
		assert.Error(t, err, "expected parseTime to reject %q", input)
	}

	// Escaped JSON string in timeDecoder still decodes via JSON unmarshaling.
	rows, err := decodeTestRows(t, []queryColumn{{Name: "d", Type: "date", TypeSignature: typeSignature{RawType: "date"}}}, time.UTC, `[["\u0032026-10-07"]]`)
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 10, 7, 0, 0, 0, 0, time.UTC), rows[0][0])
}

// decodeTestRows decodes page with the decoders of columns, whose type
// arguments are the raw JSON the server sends.
func decodeTestRows(t *testing.T, columns []queryColumn, location *time.Location, page string) ([]queryData, error) {
	t.Helper()
	for i := range columns {
		require.NoError(t, unmarshalArguments(&columns[i].TypeSignature))
	}
	decoder, err := newRowsDecoder(columns, location)
	require.NoError(t, err)
	return decoder.decodeRows([]byte(page), 0)
}

// The server names the zone of every TIMESTAMP WITH TIME ZONE value, so only
// zone IDs are loaded; other spellings of a zone would each stay cached.
func TestLoadZoneAcceptsOnlyZoneIDs(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"Europe/Warsaw", "America/Argentina/Buenos_Aires", "Etc/GMT+5", "UTC"} {
		_, err := loadZone(name)
		assert.NoError(t, err, name)
	}
	for _, name := range []string{"Europe/./Warsaw", "Europe//Warsaw", "Europe/Warsaw/", "/Europe/Warsaw", "Europe/../Europe/Warsaw", "Europe/Warsaw ", "", "Local"} {
		_, err := loadZone(name)
		assert.Error(t, err, name)
	}
}

// Not parallel, so that no other test loads a zone while the cache is full.
func TestLoadZoneStopsCachingAtLimit(t *testing.T) {
	cached := cachedZones.Load()
	t.Cleanup(func() { cachedZones.Store(cached) })
	cachedZones.Store(maxCachedZones)

	location, err := loadZone("Antarctica/Troll")

	require.NoError(t, err)
	assert.Equal(t, "Antarctica/Troll", location.String())
	_, ok := zones.Load("Antarctica/Troll")
	assert.False(t, ok)
	assert.Equal(t, int64(maxCachedZones), cachedZones.Load())
}
