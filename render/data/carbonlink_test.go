package data

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"runtime"
	"sort"
	"testing"
	"time"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/helper/point"
	graphitePickle "github.com/lomik/graphite-pickle"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type carbonlinkMocked struct {
	mock.Mock
}

func (c *carbonlinkMocked) CacheQueryMulti(ctx context.Context, metrics []string) (map[string][]graphitePickle.DataPoint, error) {
	args := c.Called(ctx, metrics)
	return args.Get(0).(map[string][]graphitePickle.DataPoint), args.Error(1)
}

func TestSetCarbonlingClient(t *testing.T) {
	assert.Nil(t, carbonlink, "client is set in the begining of tests")

	cfg := config.New()
	cfg.Carbonlink.Server = "localhost:0"
	setCarbonlinkClient(&cfg.Carbonlink)
	assert.NotNil(t, carbonlink, "client is not set aftert setCarbonlinkClient")
	assert.IsType(t, &graphitePickle.CarbonlinkClient{}, carbonlink.carbonlinkFetcher, "")
	carbonlink = nil
}

func TestQueryCarbonlink(t *testing.T) {
	carbonlink = nil

	res := make(map[string][]graphitePickle.DataPoint)
	metrics := []string{"metric1", "metric2"}
	dataPoints := []graphitePickle.DataPoint{
		{
			Timestamp: 1500000000,
			Value:     13,
		},
		{
			Timestamp: 1500000060,
			Value:     14,
		},
	}

	for _, m := range metrics {
		res[m] = dataPoints
	}

	testGrCarbonlinkClient := new(carbonlinkMocked)
	testGrCarbonlinkClient.On("CacheQueryMulti", mock.AnythingOfType("*context.timerCtx"), metrics).Return(res, nil)
	carbonlink = &carbonlinkClient{testGrCarbonlinkClient, time.Duration(0)}

	now := uint32(time.Now().Unix())
	points := queryCarbonlink(context.Background(), carbonlink, metrics)()
	// Result points.metrics are not ordered
	pMetrics := []string{points.MetricName(1), points.MetricName(2)}
	i := 0

	for _, m := range pMetrics {
		for _, dp := range dataPoints {
			// There is a tiny chance that point will have greated Timestamp than now. Here we test it's at most the next second
			assert.GreaterOrEqual(t, uint32(1), (points.List()[i].Timestamp - now), "difference between now and point.Timestamp is greater than 1")

			expectedPoint := point.Point{MetricID: points.MetricID(m), Value: dp.Value, Time: uint32(dp.Timestamp), Timestamp: points.List()[i].Timestamp}
			assert.Equal(t, expectedPoint, points.List()[i], "point is not correct")

			i++
		}
	}

	sort.Strings(pMetrics)
	assert.Equal(t, metrics, pMetrics, "sorted points.metrics is not the same as in request")

	carbonlink = nil
	emptyPoints := queryCarbonlink(context.Background(), carbonlink, metrics)()
	assert.Nil(t, emptyPoints, "points are not nil")
}

// TestCarbonlinkDeclaredLengthBounded checks that a carbonlink reply whose pickle
// BINSTRING declares a length far larger than the received frame body cannot force
// a large allocation: the decoder must bound its preallocation by what it received,
// the fetch must degrade to an empty point set, and the daemon must survive.
// The frame is 9 bytes on the wire: 4-byte big-endian frame length 5, then the
// 5-byte pickle body: opcode 'T' (BINSTRING) + 4-byte little-endian declared
// length 0x10000000 (256 MiB) with no payload bytes.
func TestCarbonlinkDeclaredLengthBounded(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()

	// reply frames are served by a goroutine; each connection gets one request
	// (read and discarded) and the malformed reply
	declaredLength := uint32(256 << 20) // 256 MiB, fits in 4 bytes
	body := []byte{'T', byte(declaredLength), byte(declaredLength >> 8), byte(declaredLength >> 16), byte(declaredLength >> 24)}
	require.Equal(t, uint32(0x10000000), declaredLength)
	require.Len(t, body, 5)

	frame := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(body)))
	copy(frame[4:], body)

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return // listener closed
			}

			go func() {
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

				// consume the framed cache-query request
				var size [4]byte
				if _, err := io.ReadFull(conn, size[:]); err != nil {
					return
				}

				reqBody := make([]byte, binary.BigEndian.Uint32(size[:]))
				if _, err := io.ReadFull(conn, reqBody); err != nil {
					return
				}

				if _, err := conn.Write(frame); err != nil {
					return
				}
			}()
		}
	}()

	cl := &carbonlinkClient{
		carbonlinkFetcher: graphitePickle.NewCarbonlinkClient(listener.Addr().String(), 1, 1, 2*time.Second, 2*time.Second),
		totalTimeout:      3 * time.Second,
	}

	var before, after runtime.MemStats

	runtime.ReadMemStats(&before)

	points := queryCarbonlink(context.Background(), cl, []string{"probe.metric"})()

	runtime.ReadMemStats(&after)

	delta := after.TotalAlloc - before.TotalAlloc
	assert.Less(t, delta, uint64(8)<<20, "decoder allocated %d bytes for a 9-byte reply", delta)
	assert.NotNil(t, points, "points are nil")
	assert.Equal(t, 0, points.Len(), "points are not empty")
}
