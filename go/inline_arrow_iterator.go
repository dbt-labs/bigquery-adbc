// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bigquery

import (
	"encoding/base64"
	"fmt"
	"strings"

	"cloud.google.com/go/bigquery"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/memory"
	bq "google.golang.org/api/bigquery/v2"
	"google.golang.org/api/iterator"
)

type inlineArrowIterator struct {
	bqSchema    bigquery.Schema
	arrowSchema []byte
	arrowBatch  []byte
}

var _ bigquery.ArrowIterator = &inlineArrowIterator{}

func newInlineArrowIterator(bqSchema bigquery.Schema, arrowSchema *bq.ArrowSchema, batch *bq.ArrowRecordBatch) (*inlineArrowIterator, error) {
	schemaBytes, err := base64.StdEncoding.DecodeString(arrowSchema.SerializedSchema)
	if err != nil {
		return nil, fmt.Errorf("failed to decode Arrow schema: %w", err)
	}

	batchBytes, err := base64.StdEncoding.DecodeString(batch.SerializedRecordBatch)
	if err != nil {
		return nil, fmt.Errorf("failed to decode Arrow record batch: %w", err)
	}

	// XXX: strip weird extension types that Google inserts
	schema, err := flight.DeserializeSchema(schemaBytes, memory.DefaultAllocator)
	if err != nil {
		return nil, fmt.Errorf("failed to deserialize Arrow schema: %w", err)
	}
	fields := schema.Fields()
	for i := range schema.Fields() {
		unmangleBigQueryArrowType(&fields[i])
		md := fields[i].Metadata.ToMap()
		if typeName := guessBigQueryTypeFromArrowType(fields[i].Type, md); typeName != "" {
			md["BIGQUERY:type"] = typeName
			fields[i].Metadata = arrow.MetadataFrom(md)
		}
	}
	schemaBytes = flight.SerializeSchema(arrow.NewSchema(fields, nil), memory.DefaultAllocator)
	// strip the IPC end-of-stream
	schemaBytes = schemaBytes[:len(schemaBytes)-8]

	return &inlineArrowIterator{
		bqSchema:    bqSchema,
		arrowSchema: schemaBytes,
		arrowBatch:  batchBytes,
	}, nil
}

func (it *inlineArrowIterator) Next() (*bigquery.ArrowRecordBatch, error) {
	if it.arrowBatch == nil {
		return nil, iterator.Done
	}

	data := it.arrowBatch
	it.arrowBatch = nil
	return &bigquery.ArrowRecordBatch{
		Data:   data,
		Schema: it.arrowSchema,
	}, nil
}

func (it *inlineArrowIterator) Schema() bigquery.Schema {
	return it.bqSchema
}

func (it *inlineArrowIterator) SerializedArrowSchema() []byte {
	return it.arrowSchema
}

func guessBigQueryTypeFromArrowType(dt arrow.DataType, md map[string]string) string {
	// Google doesn't want to return the BigQuery schema, so emulate BIGQUERY:type by guessing it from the Arrow type

	switch md["ARROW:extension:name"] {
	case "arrow.json":
		return "JSON"
	case "geoarrow.wkt":
		return "GEOGRAPHY"
	}

	switch ty := dt.(type) {
	case *arrow.BinaryType:
		return "BYTES"
	case *arrow.BooleanType:
		return "BOOLEAN"
	case *arrow.Date32Type:
		return "DATE"
	case *arrow.Decimal128Type:
		return "NUMERIC"
	case *arrow.Decimal256Type:
		return "BIGNUMERIC"
	case *arrow.Float64Type:
		return "FLOAT"
	case *arrow.Int64Type:
		return "INTEGER"
	case *arrow.MonthDayNanoIntervalType:
		return "INTERVAL"
	case *arrow.ListType:
		field := ty.ElemField()
		fieldMd := field.Metadata.ToMap()
		return fmt.Sprintf("ARRAY<%s>", guessBigQueryTypeFromArrowType(field.Type, fieldMd))
	case *arrow.StringType:
		return "STRING"
	case *arrow.StructType:
		// XXX: this can't differentiate between a STRUCT with these names and an actual RANGE
		var b strings.Builder
		fields := ty.Fields()

		if len(fields) == 2 && fields[0].Name == "start" && fields[1].Name == "end" && arrow.TypeEqual(fields[0].Type, fields[1].Type) {
			b.WriteString("RANGE<")
			b.WriteString(guessBigQueryTypeFromArrowType(fields[0].Type, fields[0].Metadata.ToMap()))
			b.WriteString(">")
			return b.String()
		}

		b.WriteString("STRUCT<")
		for i, field := range ty.Fields() {
			if i > 0 {
				b.WriteString(", ")
			}
			fieldMd := field.Metadata.ToMap()
			fmt.Fprintf(&b, "%s %s", quoteIdentifier(field.Name), guessBigQueryTypeFromArrowType(field.Type, fieldMd))
		}
		b.WriteString(">")
		return b.String()
	case *arrow.Time32Type:
		return "TIME"
	case *arrow.Time64Type:
		return "TIME"
	case *arrow.TimestampType:
		if ty.TimeZone == "" {
			return "DATETIME"
		} else {
			return "TIMESTAMP"
		}
	}

	return ""
}

func unmangleBigQueryArrowType(field *arrow.Field) {
	// BigQuery screws up the Arrow schema in two ways.
	// - It doesn't use standard extension types. It also injects its own nonstandard types.
	// - It applies the extension type to the LIST field instead of the inner field, treating it sort of like how Parquet works or how its own schema works (type with repeated field).
	// Undo those and produce a proper Arrow schema.

	m := field.Metadata.ToMap()
	switch m["ARROW:extension:name"] {
	case "google:sqlType:json":
		m["ARROW:extension:name"] = "arrow.json"
		delete(m, "ARROW:extension:metadata")
	case "google:sqlType:geography":
		m["ARROW:extension:name"] = "geoarrow.wkt"
		// TODO: factor this out
		m["ARROW:extension:metadata"] = `{"crs": "EPSG:4326", "crs_type": "authority_code", "edges": "spherical"}`
	default:
		delete(m, "ARROW:extension:name")
		delete(m, "ARROW:extension:metadata")
	}

	switch childType := field.Type.(type) {
	case *arrow.ListType:
		child := childType.ElemField()
		unmangleBigQueryArrowType(&child)

		childMd := child.Metadata.ToMap()
		if val, ok := m["ARROW:extension:name"]; ok {
			childMd["ARROW:extension:name"] = val
			delete(m, "ARROW:extension:name")
		}
		if val, ok := m["ARROW:extension:metadata"]; ok {
			childMd["ARROW:extension:metadata"] = val
			delete(m, "ARROW:extension:metadata")
		}
		child.Metadata = arrow.MetadataFrom(childMd)
		field.Type = arrow.ListOfField(child)
	case *arrow.StructType:
		children := childType.Fields()
		for i := range children {
			unmangleBigQueryArrowType(&children[i])
		}
		field.Type = arrow.StructOf(children...)
	}

	field.Metadata = arrow.MetadataFrom(m)
}
