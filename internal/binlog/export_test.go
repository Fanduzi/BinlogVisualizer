package binlog

// NewLegacyParserForTest forces file events through go-mysql without enabling
// row capture or changing the events seen by an analyze consumer.
func NewLegacyParserForTest() Parser {
	return &parser{}
}
