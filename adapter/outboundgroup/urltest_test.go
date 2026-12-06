package outboundgroup

import (
	"context"
	"testing"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/adapter/provider"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/stretchr/testify/require"
)

type stubProxy struct {
	C.Proxy
	name            string
	adapterType     C.AdapterType
	alive           bool
	delay           uint16
	lastExpectedRaw string
}

func newStubProxy(name string, adapterType C.AdapterType, alive bool, delay uint16) *stubProxy {
	return &stubProxy{
		Proxy:       adapter.NewProxy(outbound.NewDirect()),
		name:        name,
		adapterType: adapterType,
		alive:       alive,
		delay:       delay,
	}
}

func (s *stubProxy) Name() string                      { return s.name }
func (s *stubProxy) Type() C.AdapterType               { return s.adapterType }
func (s *stubProxy) AliveForTestUrl(string) bool       { return s.alive }
func (s *stubProxy) LastDelayForTestUrl(string) uint16 {
	if !s.alive || s.delay == 0 {
		return 0xffff
	}
	return s.delay
}

func (s *stubProxy) URLTest(_ context.Context, _ string, expectedStatus utils.IntRanges[uint16]) (uint16, error) {
	s.lastExpectedRaw = expectedStatus.String()
	return s.delay, nil
}

func TestURLTestTreatsHysteriaAndTuicAsLastResortAndPreemptsWithoutTolerance(t *testing.T) {
	deadFirst := newStubProxy("dead-first", C.Vless, false, 0)
	hy2Fast := newStubProxy("hy2-fast", C.Hysteria2, true, 35)
	vlessSteady := newStubProxy("vless-steady", C.Vless, true, 120)

	pd, err := provider.NewCompatibleProvider("pool", []C.Proxy{deadFirst, hy2Fast, vlessSteady}, nil)
	require.NoError(t, err)

	group, err := NewURLTest(
		GroupCommonOption{
			Name:           "Auto",
			URL:            testUrl,
			ExpectedStatus: "204",
		},
		URLTestOption{Tolerance: 150},
		adapter.NewProxy(outbound.NewDirect()),
		[]P.ProxyProvider{pd},
	)
	require.NoError(t, err)

	// 1. Even though hy2-fast is 85ms faster and tolerance=150, VLESS wins while alive.
	require.Equal(t, "vless-steady", group.Now())

	// 2. When all non-QUIC nodes fail, Hysteria2 is used as last resort.
	vlessSteady.alive = false
	group.fastSingle.Reset()
	require.Equal(t, "hy2-fast", group.Now())

	// 3. As soon as a non-QUIC node recovers (even at 180ms vs 35ms within tolerance=150),
	// URLTest immediately preempts Hysteria2 without waiting on tolerance stickiness.
	vlessSteady.delay = 180
	vlessSteady.alive = true
	group.fastSingle.Reset()
	require.Equal(t, "vless-steady", group.Now())
}

func TestURLTestAndFallbackHonorConfiguredExpectedStatusWhenCallerOmitsIt(t *testing.T) {
	hy2First := newStubProxy("hy2-first", C.Hysteria2, true, 30)
	vlessSecond := newStubProxy("vless-second", C.Vless, true, 60)

	pd, err := provider.NewCompatibleProvider("pool", []C.Proxy{hy2First, vlessSecond}, nil)
	require.NoError(t, err)

	ut, err := NewURLTest(
		GroupCommonOption{
			Name:           "Telegram",
			URL:            "https://core.telegram.org",
			ExpectedStatus: "200",
		},
		URLTestOption{Tolerance: 100},
		adapter.NewProxy(outbound.NewDirect()),
		[]P.ProxyProvider{pd},
	)
	require.NoError(t, err)
	_, err = ut.URLTest(context.Background(), "", nil)
	require.NoError(t, err)
	require.Equal(t, "200", vlessSecond.lastExpectedRaw)

	fb, err := NewFallback(
		GroupCommonOption{
			Name:           "Fallback",
			URL:            testUrl,
			ExpectedStatus: "204",
		},
		FallbackOption{},
		adapter.NewProxy(outbound.NewDirect()),
		[]P.ProxyProvider{pd},
	)
	require.NoError(t, err)
	require.Equal(t, "vless-second", fb.Now())

	vlessSecond.alive = false
	require.Equal(t, "hy2-first", fb.Now())

	vlessSecond.alive = true
	require.Equal(t, "vless-second", fb.Now())
}
