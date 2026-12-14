package mqlite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/mqlitehq/mqlite-go/internal/wire"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type receiveRecord struct {
	max       int
	waitMs    int64
	mode      receiveMode
	attemptID string
}

type settleRecord struct {
	op     string
	queue  string
	seq    int64
	token  string
	delay  int64
	reason string
	detail string
}

type fakeReceiveSource struct {
	mu         sync.Mutex
	receives   []receiveRecord
	settles    []settleRecord
	receiveFn  func(context.Context, int, receiveRecord) ([]*Message, error)
	settleErr  error
	settleFn   func(settleRecord, int) error
	renewFn    func(int) error
	renewCalls int
	renewed    chan struct{}
}

type blockingRenewSettler struct {
	renewStarted     chan struct{}
	renewCanceled    chan struct{}
	allowRenewReturn chan struct{}
	completeCalled   chan struct{}

	mu         sync.Mutex
	operations []string
}

type concurrentLeaseSource struct {
	*fakeReceiveSource
	calls   int32
	both    chan struct{}
	release chan struct{}
}

type deadlineLeaseSource struct {
	*fakeReceiveSource
	renewLeaseFn   func(context.Context, *Message) (time.Time, error)
	renewalLeaseFn func(context.Context, *Message) (renewalLease, error)
}

// confirmedSubsecondClient observes acceptance at the next renewal boundary:
// entry after two successful RPCs proves the Receiver consumed both lease ACKs.
// The observer does not send a third HTTP request or change a returned lease.
type confirmedSubsecondClient struct {
	*Client
	confirmed   int32
	twoAccepted chan struct{}
	once        sync.Once
	single      bool
	faultHits   int32
}

func (s *confirmedSubsecondClient) renewLease(ctx context.Context, message *Message) (renewalLease, error) {
	if atomic.LoadInt32(&s.confirmed) >= 2 {
		s.once.Do(func() { close(s.twoAccepted) })
		<-ctx.Done()
		return renewalLease{}, ctx.Err()
	}
	if s.single && atomic.LoadInt32(&s.confirmed) >= 1 {
		atomic.AddInt32(&s.faultHits, 1)
		<-ctx.Done()
		return renewalLease{}, ctx.Err()
	}
	lease, err := s.Client.renewLease(ctx, message)
	if err == nil && ctx.Err() == nil && lease.deadline.After(time.Now().Add(leaseDeadlineSafety)) {
		atomic.AddInt32(&s.confirmed, 1)
	}
	return lease, err
}

func (s *deadlineLeaseSource) renewLease(ctx context.Context, message *Message) (renewalLease, error) {
	if s.renewalLeaseFn != nil {
		return s.renewalLeaseFn(ctx, message)
	}
	deadline, err := s.renewLeaseFn(ctx, message)
	return renewalLease{
		deadline:          deadline,
		responseRTT:       message.leaseResponseRTT,
		clockResolution:   message.leaseClockResolution,
		clockUnavailable:  message.leaseClockUnavailable,
		deadlineUntrusted: deadline.IsZero(),
	}, err
}

func (s *concurrentLeaseSource) renewLease(context.Context, *Message) (renewalLease, error) {
	if atomic.AddInt32(&s.calls, 1) == 2 {
		close(s.both)
	}
	<-s.release
	return renewalLease{deadline: time.Now().Add(time.Second)}, nil
}

func newBlockingRenewSettler() *blockingRenewSettler {
	return &blockingRenewSettler{
		renewStarted:     make(chan struct{}),
		renewCanceled:    make(chan struct{}),
		allowRenewReturn: make(chan struct{}),
		completeCalled:   make(chan struct{}),
	}
}

func (s *blockingRenewSettler) record(operation string) {
	s.mu.Lock()
	s.operations = append(s.operations, operation)
	s.mu.Unlock()
}

func (s *blockingRenewSettler) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.operations...)
}

func (s *blockingRenewSettler) complete(context.Context, string, int64, string) error {
	s.record("complete")
	close(s.completeCalled)
	return nil
}

func (s *blockingRenewSettler) abandon(context.Context, string, int64, string, int64) error {
	s.record("abandon")
	return nil
}

func (s *blockingRenewSettler) reject(context.Context, string, int64, string, string, string) error {
	return nil
}

func (s *blockingRenewSettler) deferMsg(context.Context, string, int64, string) error {
	return nil
}

func (s *blockingRenewSettler) renew(ctx context.Context, _ string, _ int64, _ string) error {
	close(s.renewStarted)
	select {
	case <-ctx.Done():
		close(s.renewCanceled)
		<-s.allowRenewReturn
	case <-s.allowRenewReturn:
	}
	s.record("renew returned")
	return ctx.Err()
}

func (s *fakeReceiveSource) receiveOne(ctx context.Context, queue string, max int, waitMs int64, mode receiveMode, attemptID string) ([]*Message, error) {
	s.mu.Lock()
	record := receiveRecord{max: max, waitMs: waitMs, mode: mode, attemptID: attemptID}
	s.receives = append(s.receives, record)
	call := len(s.receives)
	fn := s.receiveFn
	s.mu.Unlock()
	if fn == nil {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return fn(ctx, call, record)
}

func (s *fakeReceiveSource) recordSettle(record settleRecord) error {
	s.mu.Lock()
	s.settles = append(s.settles, record)
	err := s.settleErr
	settleFn := s.settleFn
	settleCall := len(s.settles)
	renewed := s.renewed
	var renewFn func(int) error
	var renewCall int
	if record.op == "renew" {
		s.renewCalls++
		renewCall = s.renewCalls
		renewFn = s.renewFn
	}
	s.mu.Unlock()
	if settleFn != nil {
		return settleFn(record, settleCall)
	}
	if record.op == "renew" && renewed != nil {
		select {
		case renewed <- struct{}{}:
		default:
		}
	}
	if renewFn != nil {
		return renewFn(renewCall)
	}
	return err
}

func (s *fakeReceiveSource) complete(ctx context.Context, queue string, seq int64, token string) error {
	return s.recordSettle(settleRecord{op: "complete", queue: queue, seq: seq, token: token})
}

func (s *fakeReceiveSource) abandon(ctx context.Context, queue string, seq int64, token string, delay int64) error {
	return s.recordSettle(settleRecord{op: "abandon", queue: queue, seq: seq, token: token, delay: delay})
}

func (s *fakeReceiveSource) reject(ctx context.Context, queue string, seq int64, token, reason, detail string) error {
	return s.recordSettle(settleRecord{op: "reject", queue: queue, seq: seq, token: token, reason: reason, detail: detail})
}

func (s *fakeReceiveSource) deferMsg(ctx context.Context, queue string, seq int64, token string) error {
	return s.recordSettle(settleRecord{op: "defer", queue: queue, seq: seq, token: token})
}

func (s *fakeReceiveSource) renew(ctx context.Context, queue string, seq int64, token string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.recordSettle(settleRecord{op: "renew", queue: queue, seq: seq, token: token})
}

func (s *fakeReceiveSource) message(seq int64) *Message {
	return &Message{
		SequenceNumber: seq,
		LockedUntil:    time.Now().Add(time.Minute),
		queue:          "jobs",
		lockToken:      fmt.Sprintf("token-%d", seq),
		s:              s,
	}
}

func (s *fakeReceiveSource) receiveSnapshot() []receiveRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]receiveRecord(nil), s.receives...)
}

func (s *fakeReceiveSource) settleSnapshot() []settleRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]settleRecord(nil), s.settles...)
}

func TestMessageSettlementKeepsDeliveryIdentity(t *testing.T) {
	source := &fakeReceiveSource{}
	message := &Message{SequenceNumber: 42, queue: "orders", lockToken: "fence", s: source}
	ctx := context.Background()

	if message.LockToken() != "fence" {
		t.Fatalf("LockToken = %q", message.LockToken())
	}
	if err := message.Complete(ctx); err != nil {
		t.Fatal(err)
	}
	if err := message.Abandon(ctx, AbandonOpts{Delay: 1500 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if err := message.Reject(ctx, RejectOpts{Reason: "invalid", Detail: "bad payload"}); err != nil {
		t.Fatal(err)
	}
	if err := message.Defer(ctx); err != nil {
		t.Fatal(err)
	}
	if err := message.Renew(ctx); err != nil {
		t.Fatal(err)
	}

	got := source.settleSnapshot()
	if len(got) != 5 {
		t.Fatalf("settlements = %+v", got)
	}
	for _, record := range got {
		if record.queue != "orders" || record.seq != 42 || record.token != "fence" {
			t.Fatalf("identity changed: %+v", record)
		}
	}
	if got[1].op != "abandon" || got[1].delay != 1500 {
		t.Fatalf("abandon = %+v", got[1])
	}
	if got[2].op != "reject" || got[2].reason != "invalid" || got[2].detail != "bad payload" {
		t.Fatalf("reject = %+v", got[2])
	}
}

func TestReceiverRetryReusesAttemptIDAndCompletes(t *testing.T) {
	source := &fakeReceiveSource{}
	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		if call == 1 {
			return nil, errors.New("temporary transport failure")
		}
		if call == 2 {
			return []*Message{source.message(1)}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	var observed int32
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(error) {
		atomic.AddInt32(&observed, 1)
	})})
	receiver.receiveJitter = func(delay time.Duration) time.Duration { return delay }
	err := receiver.Run(ctx, func(context.Context, *Message) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
	receives := source.receiveSnapshot()
	if len(receives) != 2 {
		t.Fatalf("receive calls = %+v", receives)
	}
	if receives[0].attemptID == "" || receives[0].attemptID != receives[1].attemptID {
		t.Fatalf("attempt IDs = %q / %q", receives[0].attemptID, receives[1].attemptID)
	}
	if got := atomic.LoadInt32(&observed); got != 0 {
		t.Fatalf("error notifications = %d, want 0 after one recovered receive failure", got)
	}
	settles := source.settleSnapshot()
	if len(settles) != 2 || settles[0].op != "renew" || settles[1].op != "complete" {
		t.Fatalf("settlements = %+v, want replay fence then completion", settles)
	}
}

func TestReceiverRetryKeepsAttemptIDAcrossBackoff(t *testing.T) {
	source := &fakeReceiveSource{}
	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		if call <= 2 {
			return nil, errors.New("temporary transport failure")
		}
		if call == 3 {
			return []*Message{source.message(1)}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	var observed int32
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(error) {
		atomic.AddInt32(&observed, 1)
	})})
	receiver.receiveJitter = func(delay time.Duration) time.Duration { return delay }
	receiver.receiveWait = func(ctx context.Context, delay time.Duration) bool {
		return ctx.Err() == nil
	}
	err := receiver.Run(ctx, func(context.Context, *Message) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
	receives := source.receiveSnapshot()
	if len(receives) != 3 {
		t.Fatalf("receive calls = %+v", receives)
	}
	for i := 1; i < len(receives); i++ {
		if receives[i].attemptID != receives[0].attemptID {
			t.Fatalf("attempt IDs changed across retry %d: %+v", i, receives)
		}
	}
	if got := atomic.LoadInt32(&observed); got != 1 {
		t.Fatalf("error notifications = %d, want 1 after two consecutive receive failures", got)
	}
}

func TestReceiverRetryUsesBoundedDelayVectorAndOneAttemptID(t *testing.T) {
	permanent := &HTTPError{StatusCode: http.StatusForbidden, cause: ErrPermissionDenied}
	source := &fakeReceiveSource{}
	source.receiveFn = func(context.Context, int, receiveRecord) ([]*Message, error) {
		if len(source.receiveSnapshot()) <= 6 {
			return nil, errors.New("lost receive response")
		}
		return nil, permanent
	}
	receiver := newReceiver(source, "jobs", nil)
	var generated []time.Duration
	receiver.receiveJitter = func(delay time.Duration) time.Duration {
		generated = append(generated, delay)
		return delay
	}
	var waits []time.Duration
	receiver.receiveWait = func(ctx context.Context, delay time.Duration) bool {
		waits = append(waits, delay)
		return ctx.Err() == nil
	}

	err := receiver.Run(context.Background(), func(context.Context, *Message) error { return nil })
	if err != permanent {
		t.Fatalf("Run error = %v, want %v", err, permanent)
	}
	wantWaits := []time.Duration{0, 500 * time.Millisecond, time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second}
	if !equalDurations(waits, wantWaits) {
		t.Fatalf("retry waits = %v, want %v", waits, wantWaits)
	}
	wantGenerated := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second}
	if !equalDurations(generated, wantGenerated) {
		t.Fatalf("generated delays = %v, want %v", generated, wantGenerated)
	}
	receives := source.receiveSnapshot()
	if len(receives) != 7 {
		t.Fatalf("receive calls = %+v, want six transient failures and one permanent failure", receives)
	}
	for i := 1; i < len(receives); i++ {
		if receives[i].attemptID != receives[0].attemptID {
			t.Fatalf("AttemptID changed at call %d: %+v", i+1, receives)
		}
	}
}

func TestReceiverRetryUsesOnlyValid429And503Hints(t *testing.T) {
	permanent := &HTTPError{StatusCode: http.StatusForbidden, cause: ErrPermissionDenied}
	errorsByCall := []error{
		&HTTPError{StatusCode: http.StatusServiceUnavailable, cause: errors.New("draining"), retryAfter: 8 * time.Second, retryAfterOK: true},
		&HTTPError{StatusCode: http.StatusServiceUnavailable, cause: errors.New("retry now"), retryAfterOK: true},
		&HTTPError{StatusCode: http.StatusTooManyRequests, cause: errors.New("rate limited"), retryAfter: 1500 * time.Millisecond, retryAfterOK: true},
		&HTTPError{StatusCode: http.StatusInternalServerError, cause: errors.New("server error"), retryAfter: 9 * time.Second, retryAfterOK: true},
		&HTTPError{StatusCode: http.StatusServiceUnavailable, cause: errors.New("malformed hint"), retryAfter: 9 * time.Second},
		permanent,
	}
	source := &fakeReceiveSource{}
	source.receiveFn = func(context.Context, int, receiveRecord) ([]*Message, error) {
		return nil, errorsByCall[len(source.receiveSnapshot())-1]
	}
	receiver := newReceiver(source, "jobs", nil)
	receiver.receiveJitter = func(delay time.Duration) time.Duration { return delay }
	var waits []time.Duration
	receiver.receiveWait = func(ctx context.Context, delay time.Duration) bool {
		waits = append(waits, delay)
		return ctx.Err() == nil
	}

	err := receiver.Run(context.Background(), func(context.Context, *Message) error { return nil })
	if err != permanent {
		t.Fatalf("Run error = %v, want %v", err, permanent)
	}
	want := []time.Duration{8 * time.Second, 500 * time.Millisecond, 1500 * time.Millisecond, 2 * time.Second, 3 * time.Second}
	if !equalDurations(waits, want) {
		t.Fatalf("retry waits = %v, want %v", waits, want)
	}
}

func TestReceiverRetryAfterIsBoundedPacing(t *testing.T) {
	receiver := newReceiver(nil, "jobs", nil)
	receiver.receiveJitter = func(delay time.Duration) time.Duration { return delay }
	tests := []struct {
		name       string
		failures   int
		err        error
		want       time.Duration
		wantPacing bool
	}{
		{name: "first transport replay", failures: 1, err: errors.New("connection reset")},
		{name: "first zero hint remains silent and immediate", failures: 1, err: &HTTPError{StatusCode: http.StatusServiceUnavailable, retryAfterOK: true}},
		{name: "first 503 hint", failures: 1, err: &HTTPError{StatusCode: http.StatusServiceUnavailable, retryAfter: time.Second, retryAfterOK: true}, want: time.Second, wantPacing: true},
		{name: "429 hint raises generated delay", failures: 2, err: &HTTPError{StatusCode: http.StatusTooManyRequests, retryAfter: 2 * time.Second, retryAfterOK: true}, want: 2 * time.Second, wantPacing: true},
		{name: "zero hint does not erase backoff", failures: 2, err: &HTTPError{StatusCode: http.StatusServiceUnavailable, retryAfterOK: true}, want: 500 * time.Millisecond},
		{name: "server hint may exceed generated cap", failures: 5, err: &HTTPError{StatusCode: http.StatusServiceUnavailable, retryAfter: 8 * time.Second, retryAfterOK: true}, want: 8 * time.Second, wantPacing: true},
		{name: "server hint is capped", failures: 1, err: &HTTPError{StatusCode: http.StatusServiceUnavailable, retryAfter: time.Hour, retryAfterOK: true}, want: receiveRetryAfterMax, wantPacing: true},
		{name: "short hint does not lower generated delay", failures: 5, err: &HTTPError{StatusCode: http.StatusServiceUnavailable, retryAfter: time.Second, retryAfterOK: true}, want: 3 * time.Second},
		{name: "500 ignores hint", failures: 2, err: &HTTPError{StatusCode: http.StatusInternalServerError, retryAfter: 8 * time.Second, retryAfterOK: true}, want: 500 * time.Millisecond},
		{name: "408 ignores hint", failures: 2, err: &HTTPError{StatusCode: http.StatusRequestTimeout, retryAfter: 8 * time.Second, retryAfterOK: true}, want: 500 * time.Millisecond},
		{name: "missing hint uses generated delay", failures: 3, err: &HTTPError{StatusCode: http.StatusServiceUnavailable}, want: time.Second},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, paced := receiver.receiveRetryDelay(test.failures, test.err)
			if got != test.want || paced != test.wantPacing {
				t.Fatalf("receiveRetryDelay(%d, %v) = (%s, %t), want (%s, %t)", test.failures, test.err, got, paced, test.want, test.wantPacing)
			}
		})
	}

	receiver.receiveJitter = func(time.Duration) time.Duration { return 30 * time.Second }
	if got, paced := receiver.receiveRetryDelay(10, errors.New("connection reset")); got != 3*time.Second || paced {
		t.Fatalf("generated receive delay = (%s, %t), want (3s, false)", got, paced)
	}
}

func TestReceiverZeroRetryAfterDoesNotReportFirstFailure(t *testing.T) {
	first := &HTTPError{StatusCode: http.StatusServiceUnavailable, retryAfterOK: true}
	terminal := &HTTPError{StatusCode: http.StatusForbidden, cause: ErrPermissionDenied}
	source := &fakeReceiveSource{}
	source.receiveFn = func(_ context.Context, _ int, _ receiveRecord) ([]*Message, error) {
		if len(source.receiveSnapshot()) == 1 {
			return nil, first
		}
		return nil, terminal
	}
	var observed []error
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(err error) { observed = append(observed, err) })})
	receiver.receiveWait = func(ctx context.Context, delay time.Duration) bool {
		if delay != 0 {
			t.Errorf("first zero-hint delay = %s, want 0", delay)
		}
		return ctx.Err() == nil
	}
	err := receiver.Run(context.Background(), func(context.Context, *Message) error { return nil })
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("Run = %v, want ErrPermissionDenied", err)
	}
	if len(observed) != 1 || !errors.Is(observed[0], ErrPermissionDenied) {
		t.Fatalf("observed errors = %v, want only ErrPermissionDenied", observed)
	}
}

func TestReceiverRetryWaitStopsOnContextCancellation(t *testing.T) {
	source := &fakeReceiveSource{}
	source.receiveFn = func(context.Context, int, receiveRecord) ([]*Message, error) {
		return nil, &HTTPError{
			StatusCode:   http.StatusServiceUnavailable,
			cause:        errors.New("broker is draining"),
			retryAfter:   time.Hour,
			retryAfterOK: true,
		}
	}
	observed := make(chan error, 1)
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(err error) {
		observed <- err
	})})
	receiver.receiveJitter = func(delay time.Duration) time.Duration { return delay }
	waiting := make(chan time.Duration, 1)
	receiver.receiveWait = func(ctx context.Context, delay time.Duration) bool {
		waiting <- delay
		return waitContext(ctx, delay)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- receiver.Run(ctx, func(context.Context, *Message) error { return nil })
	}()
	select {
	case got := <-waiting:
		if got != receiveRetryAfterMax {
			cancel()
			t.Fatalf("Retry-After wait = %s, want %s cap", got, receiveRetryAfterMax)
		}
	case <-time.After(time.Second):
		cancel()
		t.Fatal("Receiver did not enter retry backoff")
	}
	select {
	case <-observed:
	default:
		cancel()
		t.Fatal("first paced failure was not reported before waiting")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("context cancellation did not interrupt Receive retry wait")
	}
	if receives := source.receiveSnapshot(); len(receives) != 1 {
		t.Fatalf("receive calls = %+v, want one call before canceled paced wait", receives)
	}
}

func TestReceiverSuccessStartsFreshRetryRound(t *testing.T) {
	permanent := &HTTPError{StatusCode: http.StatusForbidden, cause: ErrPermissionDenied}
	source := &fakeReceiveSource{}
	source.receiveFn = func(context.Context, int, receiveRecord) ([]*Message, error) {
		switch len(source.receiveSnapshot()) {
		case 1, 3:
			return nil, errors.New("lost receive response")
		case 2:
			return nil, nil
		default:
			return nil, permanent
		}
	}
	receiver := newReceiver(source, "jobs", nil)
	receiver.receiveJitter = func(delay time.Duration) time.Duration { return delay }
	var waits []time.Duration
	receiver.receiveWait = func(ctx context.Context, delay time.Duration) bool {
		waits = append(waits, delay)
		return ctx.Err() == nil
	}

	err := receiver.Run(context.Background(), func(context.Context, *Message) error { return nil })
	if err != permanent {
		t.Fatalf("Run error = %v, want %v", err, permanent)
	}
	if want := []time.Duration{0, 0}; !equalDurations(waits, want) {
		t.Fatalf("retry waits = %v, want %v after success reset", waits, want)
	}
	receives := source.receiveSnapshot()
	if len(receives) != 4 || receives[0].attemptID != receives[1].attemptID || receives[2].attemptID != receives[3].attemptID {
		t.Fatalf("receive attempts = %+v, want one ID per retry round", receives)
	}
	if receives[0].attemptID == receives[2].attemptID {
		t.Fatalf("successful round reused AttemptID %q", receives[0].attemptID)
	}
}

func equalDurations(got, want []time.Duration) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestReceiverRetriesBrokerCanceledReceiveWithSameAttempt(t *testing.T) {
	source := &fakeReceiveSource{}
	source.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
		switch call {
		case 1:
			return nil, &HTTPError{StatusCode: 499, cause: context.Canceled}
		case 2:
			return []*Message{source.message(1)}, nil
		default:
			<-ctx.Done()
			return nil, ctx.Err()
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	receiver := newReceiver(source, "jobs", nil)
	receiver.receiveJitter = func(delay time.Duration) time.Duration { return delay }
	err := receiver.Run(ctx, func(context.Context, *Message) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled after test shutdown", err)
	}
	receives := source.receiveSnapshot()
	if len(receives) != 2 {
		t.Fatalf("receive calls = %+v, want shutdown response then successful replay", receives)
	}
	if receives[0].attemptID == "" || receives[0].attemptID != receives[1].attemptID {
		t.Fatalf("attempt IDs = %q / %q, want one exact retry", receives[0].attemptID, receives[1].attemptID)
	}
	settles := source.settleSnapshot()
	if len(settles) != 2 || settles[0].op != "renew" || settles[1].op != "complete" {
		t.Fatalf("settlements = %+v, want replay fence then completion", settles)
	}
}

func TestReceiverSurvivesHTTPDrainAndRestartWithSameAttempt(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	firstAttempt := make(chan string, 1)
	firstServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != wire.PathReceive {
			http.NotFound(w, req)
			return
		}
		var receive wire.ReceiveRequest
		if err := json.NewDecoder(req.Body).Decode(&receive); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Connection", "close")
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(wire.ErrorBody{Code: "unavailable", Message: "broker is draining"})
		_ = listener.Close()
		firstAttempt <- receive.AttemptID
	})}
	firstDone := make(chan error, 1)
	go func() { firstDone <- firstServer.Serve(listener) }()
	defer firstServer.Close()

	client, err := Open(context.Background(), "http://"+address)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pacedObserved := make(chan error, 1)
	retryObserved := make(chan error, 1)
	receiver := client.Receiver("jobs", WithErrorHandler(func(err error) {
		if _, ok := managedReceiveRetryAfter(err); ok {
			select {
			case pacedObserved <- err:
			default:
			}
			return
		}
		select {
		case retryObserved <- err:
		default:
		}
	}))
	receiver.receiveJitter = func(delay time.Duration) time.Duration { return delay }
	requestedRetryDelay := make(chan time.Duration, 1)
	var recordFirstWait sync.Once
	receiver.receiveWait = func(ctx context.Context, delay time.Duration) bool {
		recordFirstWait.Do(func() { requestedRetryDelay <- delay })
		if delay > 5*time.Millisecond {
			delay = 5 * time.Millisecond
		}
		return waitContext(ctx, delay)
	}
	var handlerCalls int32
	runDone := make(chan error, 1)
	go func() {
		runDone <- receiver.Run(ctx, func(_ context.Context, message *Message) error {
			atomic.AddInt32(&handlerCalls, 1)
			if string(message.Body) != "after-restart" {
				t.Errorf("handler body = %q, want after-restart", message.Body)
			}
			return nil
		})
	}()

	var attemptBeforeRestart string
	select {
	case attemptBeforeRestart = <-firstAttempt:
	case <-time.After(2 * time.Second):
		t.Fatal("Receiver did not reach the draining broker")
	}
	if attemptBeforeRestart == "" {
		t.Fatal("draining Receive omitted receive_attempt_id")
	}
	select {
	case <-firstDone:
	case <-time.After(2 * time.Second):
		t.Fatal("first HTTP listener did not stop")
	}
	// Assert the unscaled policy delay before the test seam shortens its physical
	// wait. The broker's first 503 carries Retry-After: 1, so it overrides the
	// otherwise immediate first replay.
	select {
	case delay := <-requestedRetryDelay:
		if delay != time.Second {
			t.Fatalf("first retry delay = %s, want 1s from Retry-After", delay)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Receiver did not schedule the draining broker retry")
	}
	select {
	case <-pacedObserved:
	case <-time.After(2 * time.Second):
		t.Fatal("Receiver did not report the first server-paced retry")
	}
	// Wait for the following connection refusal so this covers an actual broker
	// gap, not two handlers in one process.
	select {
	case <-retryObserved:
	case <-time.After(2 * time.Second):
		t.Fatal("Receiver did not survive the between-process connection failure")
	}

	listener, err = net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("restart listener on %s: %v", address, err)
	}
	replayedAttempt := make(chan string, 1)
	completed := make(chan struct{}, 1)
	var receiveCalls int32
	secondServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		now := time.Now()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(now.UnixNano()/int64(time.Millisecond), 10))
		switch req.URL.Path {
		case wire.PathReceive:
			var receive wire.ReceiveRequest
			if err := json.NewDecoder(req.Body).Decode(&receive); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if atomic.AddInt32(&receiveCalls, 1) != 1 {
				<-req.Context().Done()
				return
			}
			replayedAttempt <- receive.AttemptID
			_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{Messages: []wire.Message{{
				SeqNumber: 1, LockToken: "lock-1", DeliveryCount: 1, Body: []byte("after-restart"),
				LockedUntilMs: now.Add(5*time.Second).UnixNano() / int64(time.Millisecond),
			}}})
		case wire.PathRenewBatch:
			_ = json.NewEncoder(w).Encode(wire.RenewBatchResponse{Results: []wire.SettleItemResult{{
				SeqNumber: 1, Ok: true,
				LockedUntilMs: now.Add(5*time.Second).UnixNano() / int64(time.Millisecond),
			}}})
		case wire.PathComplete:
			_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
			select {
			case completed <- struct{}{}:
			default:
			}
		default:
			http.NotFound(w, req)
		}
	})}
	secondDone := make(chan error, 1)
	go func() { secondDone <- secondServer.Serve(listener) }()
	defer secondServer.Close()

	select {
	case got := <-replayedAttempt:
		if got != attemptBeforeRestart {
			t.Fatalf("AttemptID changed across drain/restart: %q -> %q", attemptBeforeRestart, got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Receiver did not reconnect after broker restart")
	}
	select {
	case <-completed:
		cancel()
	case <-time.After(2 * time.Second):
		t.Fatal("Receiver did not complete the replayed message")
	}
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled after test shutdown", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Receiver did not stop after test cancellation")
	}
	if got := atomic.LoadInt32(&handlerCalls); got != 1 {
		t.Fatalf("handler calls = %d, want one", got)
	}
	if err := secondServer.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-secondDone:
	case <-time.After(2 * time.Second):
		t.Fatal("restarted HTTP server did not stop")
	}
}

func TestReceiverDoesNotRetryBrokerCanceledReceiveAfterCallerCancellation(t *testing.T) {
	source := &fakeReceiveSource{}
	ctx, cancel := context.WithCancel(context.Background())
	source.receiveFn = func(context.Context, int, receiveRecord) ([]*Message, error) {
		cancel()
		return nil, &HTTPError{StatusCode: 499, cause: context.Canceled}
	}
	receiver := newReceiver(source, "jobs", nil)
	var handlerCalls int32
	err := receiver.Run(ctx, func(context.Context, *Message) error {
		atomic.AddInt32(&handlerCalls, 1)
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want caller context cancellation", err)
	}
	if receives := source.receiveSnapshot(); len(receives) != 1 {
		t.Fatalf("receive calls = %+v, want no retry after caller cancellation", receives)
	}
	if got := atomic.LoadInt32(&handlerCalls); got != 0 {
		t.Fatalf("handler calls = %d, want none after caller cancellation", got)
	}
}

func TestReceiverStopsOnNonRetryableReceiveError(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{
			name: "redirect",
			err:  &HTTPError{StatusCode: http.StatusTemporaryRedirect, cause: errors.New("unexpected redirect")},
		},
		{
			name: "invalid argument",
			err: &HTTPError{StatusCode: http.StatusBadRequest,
				cause: fmt.Errorf("%w: invalid receive request", ErrInvalidArgument)},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := &fakeReceiveSource{}
			retried := make(chan struct{})
			source.receiveFn = func(context.Context, int, receiveRecord) ([]*Message, error) {
				if len(source.receiveSnapshot()) == 2 {
					close(retried)
				}
				return nil, test.err
			}
			observed := make(chan error, 1)
			receiver := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(err error) {
				observed <- err
			})})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			var handled int32
			go func() {
				done <- receiver.Run(ctx, func(context.Context, *Message) error {
					atomic.AddInt32(&handled, 1)
					return nil
				})
			}()

			var runErr error
			select {
			case runErr = <-done:
			case <-retried:
				cancel()
				runErr = <-done
			case <-time.After(2 * time.Second):
				cancel()
				<-done
				t.Fatal("Run did not return or retry the non-retryable receive error")
			}
			if runErr != test.err {
				t.Fatalf("Run error = %v, want original error %v", runErr, test.err)
			}
			if receives := source.receiveSnapshot(); len(receives) != 1 {
				t.Fatalf("receive calls = %+v, want exactly one", receives)
			}
			if got := atomic.LoadInt32(&handled); got != 0 {
				t.Fatalf("handler calls = %d, want 0", got)
			}
			select {
			case got := <-observed:
				if got != test.err {
					t.Fatalf("error notification = %v, want %v", got, test.err)
				}
			default:
				t.Fatal("non-retryable receive error was not reported")
			}
			select {
			case got := <-observed:
				t.Fatalf("extra error notification = %v", got)
			default:
			}
		})
	}
}

func TestReceiverDoesNotDispatchSuccessfulReceiveAfterCancellation(t *testing.T) {
	source := &fakeReceiveSource{}
	receiveStarted := make(chan struct{})
	source.receiveFn = func(ctx context.Context, _ int, _ receiveRecord) ([]*Message, error) {
		close(receiveStarted)
		<-ctx.Done()
		return []*Message{source.message(1)}, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	receiver := newReceiver(source, "jobs", nil)
	var handled int32
	done := make(chan error, 1)
	go func() {
		done <- receiver.Run(ctx, func(context.Context, *Message) error {
			atomic.AddInt32(&handled, 1)
			return nil
		})
	}()
	select {
	case <-receiveStarted:
	case <-time.After(2 * time.Second):
		cancel()
		<-done
		t.Fatal("Receive did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not release canceled Receive reservations")
	}
	if got := atomic.LoadInt32(&handled); got != 0 {
		t.Fatalf("handler calls after canceled Receive = %d, want 0", got)
	}
	if settles := source.settleSnapshot(); len(settles) != 0 {
		t.Fatalf("settlements after canceled Receive = %+v, want none", settles)
	}
}

func TestReceiverDoesNotApplyReplayExpiryFilterToFirstSuccess(t *testing.T) {
	source := &fakeReceiveSource{}
	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		if call == 1 {
			message := source.message(1)
			message.LockedUntil = time.Now().Add(5 * time.Millisecond)
			return []*Message{message}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	var handled int32
	receiver := newReceiver(source, "jobs", nil)
	err := receiver.Run(ctx, func(context.Context, *Message) error {
		atomic.AddInt32(&handled, 1)
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context canceled", err)
	}
	if got := atomic.LoadInt32(&handled); got != 1 {
		t.Fatalf("near-expiry first-success handler calls = %d, want 1", got)
	}
	if receives := source.receiveSnapshot(); len(receives) != 1 {
		t.Fatalf("receive calls = %+v, want one successful first attempt", receives)
	}
	settles := source.settleSnapshot()
	if len(settles) != 1 || settles[0].op != "complete" || settles[0].seq != 1 {
		t.Fatalf("settlements = %+v, want first message completed", settles)
	}
}

func TestReceiverDiscardsZeroDeadlineOnFirstSuccess(t *testing.T) {
	source := &fakeReceiveSource{}
	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		switch call {
		case 1:
			message := source.message(1)
			message.LockedUntil = time.Time{}
			return []*Message{message}, nil
		case 2:
			return []*Message{source.message(2)}, nil
		default:
			<-ctx.Done()
			return nil, ctx.Err()
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	var handled int64
	var observed int32
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(err error) {
		if !errors.Is(err, ErrLockLost) {
			t.Errorf("error notification = %v, want ErrLockLost", err)
		}
		atomic.AddInt32(&observed, 1)
	})})
	err := receiver.Run(ctx, func(_ context.Context, message *Message) error {
		atomic.StoreInt64(&handled, message.SequenceNumber)
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context canceled", err)
	}
	if got := atomic.LoadInt64(&handled); got != 2 {
		t.Fatalf("handled sequence = %d, want fresh message 2", got)
	}
	receives := source.receiveSnapshot()
	if len(receives) != 2 || receives[0].attemptID == receives[1].attemptID {
		t.Fatalf("receive attempts = %+v, want a fresh ID after unusable first response", receives)
	}
	if got := atomic.LoadInt32(&observed); got != 1 {
		t.Fatalf("error notifications = %d, want one ErrLockLost", got)
	}
	settles := source.settleSnapshot()
	if len(settles) != 1 || settles[0].seq != 2 || settles[0].op != "complete" {
		t.Fatalf("settlements = %+v, want only fresh message completed", settles)
	}
}

func TestReceiverDoesNotDispatchRemainderWhenLeaseNotificationCancels(t *testing.T) {
	source := &fakeReceiveSource{}
	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		if call == 1 {
			zero := source.message(1)
			zero.LockedUntil = time.Time{}
			return []*Message{zero, source.message(2)}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	var observed int32
	var handled int32
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithConcurrency(2),
		WithPrefetch(2),
		WithErrorHandler(func(err error) {
			if !errors.Is(err, ErrLockLost) {
				t.Errorf("error notification = %v, want ErrLockLost", err)
			}
			atomic.AddInt32(&observed, 1)
			cancel()
		}),
	})
	err := receiver.Run(ctx, func(context.Context, *Message) error {
		atomic.AddInt32(&handled, 1)
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context canceled", err)
	}
	if got := atomic.LoadInt32(&observed); got != 1 {
		t.Fatalf("error notifications = %d, want 1", got)
	}
	if got := atomic.LoadInt32(&handled); got != 0 {
		t.Fatalf("handler calls after notification canceled Run = %d, want 0", got)
	}
	if settles := source.settleSnapshot(); len(settles) != 0 {
		t.Fatalf("settlements after notification canceled Run = %+v, want none", settles)
	}
}

func TestReceiverFencesStaleReceiveReplayBeforeDispatch(t *testing.T) {
	tests := []struct {
		name           string
		deadline       func() time.Time
		wantSequence   int64
		wantReceives   int
		wantErrors     int32
		wantOperations []string
	}{
		{name: "zero deadline", deadline: func() time.Time { return time.Time{} }, wantSequence: 2, wantReceives: 3, wantErrors: 1, wantOperations: []string{"complete"}},
		{name: "expired deadline", deadline: func() time.Time { return time.Now().Add(-time.Second) }, wantSequence: 1, wantReceives: 2, wantOperations: []string{"renew", "complete"}},
		{name: "inside safety window", deadline: func() time.Time { return time.Now().Add(5 * time.Millisecond) }, wantSequence: 1, wantReceives: 2, wantOperations: []string{"renew", "complete"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := &fakeReceiveSource{}
			source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
				switch call {
				case 1:
					return nil, errors.New("lost receive response")
				case 2:
					message := source.message(1)
					message.LockedUntil = test.deadline()
					return []*Message{message}, nil
				case 3:
					return []*Message{source.message(2)}, nil
				default:
					<-ctx.Done()
					return nil, ctx.Err()
				}
			}
			ctx, cancel := context.WithCancel(context.Background())
			var handled int64
			var observed int32
			receiver := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(err error) {
				if !errors.Is(err, ErrLockLost) {
					t.Errorf("error notification = %v, want ErrLockLost", err)
				}
				atomic.AddInt32(&observed, 1)
			})})
			err := receiver.Run(ctx, func(_ context.Context, message *Message) error {
				atomic.StoreInt64(&handled, message.SequenceNumber)
				cancel()
				return nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error = %v, want context canceled", err)
			}
			if got := atomic.LoadInt64(&handled); got != test.wantSequence {
				t.Fatalf("handled sequence = %d, want %d", got, test.wantSequence)
			}
			receives := source.receiveSnapshot()
			if len(receives) != test.wantReceives {
				t.Fatalf("receive calls = %+v, want %d", receives, test.wantReceives)
			}
			if receives[0].attemptID == "" || receives[0].attemptID != receives[1].attemptID {
				t.Fatalf("replay attempt IDs = %q / %q, want equal non-empty IDs", receives[0].attemptID, receives[1].attemptID)
			}
			if len(receives) > 2 && receives[2].attemptID == receives[0].attemptID {
				t.Fatalf("fresh receive reused stale attempt ID %q", receives[2].attemptID)
			}
			if got := atomic.LoadInt32(&observed); got != test.wantErrors {
				t.Fatalf("error notifications = %d, want %d", got, test.wantErrors)
			}
			settles := source.settleSnapshot()
			if len(settles) != len(test.wantOperations) {
				t.Fatalf("settlements = %+v, want operations %v", settles, test.wantOperations)
			}
			for i, operation := range test.wantOperations {
				if settles[i].op != operation || settles[i].seq != test.wantSequence {
					t.Fatalf("settlements = %+v, want operations %v for sequence %d", settles, test.wantOperations, test.wantSequence)
				}
			}
		})
	}
}

func TestReceiverRetriesExactTerminalSettlement(t *testing.T) {
	tests := []struct {
		name       string
		handlerErr error
		wantOp     string
		firstErr   error
	}{
		{name: "complete transport", wantOp: "complete", firstErr: errors.New("connection reset")},
		{name: "abandon transport", handlerErr: errors.New("handler failed"), wantOp: "abandon", firstErr: errors.New("connection reset")},
		{name: "complete request deadline", wantOp: "complete", firstErr: context.DeadlineExceeded},
		{name: "abandon request deadline", handlerErr: errors.New("handler failed"), wantOp: "abandon", firstErr: context.DeadlineExceeded},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := &fakeReceiveSource{}
			source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
				if call == 1 {
					return []*Message{source.message(7)}, nil
				}
				<-ctx.Done()
				return nil, ctx.Err()
			}
			source.settleFn = func(record settleRecord, call int) error {
				if call == 1 {
					return test.firstErr
				}
				return nil
			}
			var observed int32
			ctx, cancel := context.WithCancel(context.Background())
			receiver := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(error) {
				atomic.AddInt32(&observed, 1)
			})})
			receiver.settleBackoff = time.Millisecond
			receiver.maxSettleBackoff = 4 * time.Millisecond
			receiver.jitter = func(delay time.Duration) time.Duration { return delay }
			err := receiver.Run(ctx, func(context.Context, *Message) error {
				cancel()
				return test.handlerErr
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error = %v", err)
			}
			settles := source.settleSnapshot()
			if len(settles) != 2 || settles[0] != settles[1] || settles[0].op != test.wantOp {
				t.Fatalf("settlement attempts = %+v, want two identical %s requests", settles, test.wantOp)
			}
			if got := atomic.LoadInt32(&observed); got != 0 {
				t.Fatalf("error notifications = %d, want 0 after recovered settlement", got)
			}
		})
	}
}

func TestReceiverDoesNotRetryTerminalSettlementError(t *testing.T) {
	source := &fakeReceiveSource{settleErr: ErrLockLost}
	message := source.message(8)
	var observed int32
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(err error) {
		if !errors.Is(err, ErrLockLost) {
			t.Errorf("error notification = %v, want ErrLockLost", err)
		}
		atomic.AddInt32(&observed, 1)
	})})
	receiver.process(context.Background(), message, func(context.Context, *Message) error {
		return nil
	}, func(err error) {
		t.Errorf("unexpected fatal receiver error: %v", err)
	})
	settles := source.settleSnapshot()
	if len(settles) != 1 || settles[0].op != "complete" {
		t.Fatalf("settlement attempts = %+v, want one Complete", settles)
	}
	if got := atomic.LoadInt32(&observed); got != 1 {
		t.Fatalf("error notifications = %d, want 1", got)
	}
}

func TestReceiverStopsOnPermanentReceiveError(t *testing.T) {
	source := &fakeReceiveSource{}
	source.receiveFn = func(context.Context, int, receiveRecord) ([]*Message, error) {
		return nil, fmt.Errorf("broker rejected credential: %w", ErrPermissionDenied)
	}
	var observed int32
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(error) {
		atomic.AddInt32(&observed, 1)
	})})
	err := receiver.Run(context.Background(), func(context.Context, *Message) error { return nil })
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("Run error = %v", err)
	}
	if calls := len(source.receiveSnapshot()); calls != 1 {
		t.Fatalf("receive calls = %d", calls)
	}
	if atomic.LoadInt32(&observed) != 1 {
		t.Fatalf("error notifications = %d", observed)
	}
}

func TestReceiverPreservesPermanentErrorObservedAfterCancellation(t *testing.T) {
	source := &fakeReceiveSource{}
	source.receiveFn = func(ctx context.Context, _ int, _ receiveRecord) ([]*Message, error) {
		<-ctx.Done()
		return nil, ErrPermissionDenied
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	receiver := newReceiver(source, "jobs", nil)
	err := receiver.Run(ctx, func(context.Context, *Message) error { return nil })
	if !errors.Is(err, context.Canceled) {
		// Cancellation before Run reserves a worker prevents the receive from
		// starting; this is the normal fast-cancel path.
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}

	started := make(chan struct{})
	source.receiveFn = func(ctx context.Context, _ int, _ receiveRecord) ([]*Message, error) {
		close(started)
		<-ctx.Done()
		return nil, ErrPermissionDenied
	}
	ctx, cancel = context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- receiver.Run(ctx, func(context.Context, *Message) error { return nil })
	}()
	<-started
	cancel()
	if err = <-done; !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("Run error = %v, want ErrPermissionDenied", err)
	}
}

func TestReceiverBoundsClaimsToIdleConcurrency(t *testing.T) {
	source := &fakeReceiveSource{}
	var first int32
	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		if atomic.CompareAndSwapInt32(&first, 0, 1) {
			messages := make([]*Message, record.max)
			for i := range messages {
				messages[i] = source.message(int64(i + 1))
			}
			return messages, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithConcurrency(3), WithPrefetch(20)})
	started := make(chan struct{}, 3)
	release := make(chan struct{})
	var active int32
	var maximum int32
	var finished int32
	done := make(chan error, 1)
	go func() {
		done <- receiver.Run(ctx, func(context.Context, *Message) error {
			current := atomic.AddInt32(&active, 1)
			for {
				previous := atomic.LoadInt32(&maximum)
				if current <= previous || atomic.CompareAndSwapInt32(&maximum, previous, current) {
					break
				}
			}
			started <- struct{}{}
			<-release
			atomic.AddInt32(&active, -1)
			if atomic.AddInt32(&finished, 1) == 3 {
				cancel()
			}
			return nil
		})
	}()

	for i := 0; i < 3; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("handlers did not start")
		}
	}
	receives := source.receiveSnapshot()
	if len(receives) != 1 || receives[0].max != 3 {
		t.Fatalf("receive calls = %+v", receives)
	}
	if atomic.LoadInt32(&maximum) != 3 {
		t.Fatalf("maximum concurrency = %d", maximum)
	}
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop")
	}
}

func TestReserveWorkerPairsRollsBackPartialReservation(t *testing.T) {
	t.Run("canceled blocking pair", func(t *testing.T) {
		handlerSlots := make(chan struct{}, 1)
		totalSlots := make(chan struct{})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan int, 1)
		go func() {
			done <- reserveWorkerPairs(ctx, handlerSlots, totalSlots, 1)
		}()

		deadline := time.NewTimer(2 * time.Second)
		defer deadline.Stop()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for len(handlerSlots) == 0 {
			select {
			case <-ticker.C:
			case <-deadline.C:
				cancel()
				<-done
				t.Fatal("reservation did not acquire its first token")
			}
		}
		cancel()
		if got := <-done; got != 0 {
			t.Fatalf("reserved pairs = %d, want 0 after cancellation", got)
		}
		if len(handlerSlots) != 0 || len(totalSlots) != 0 {
			t.Fatalf("partial reservation leaked: handler=%d total=%d", len(handlerSlots), len(totalSlots))
		}
	})

	t.Run("greedy second token unavailable", func(t *testing.T) {
		handlerSlots := make(chan struct{}, 2)
		totalSlots := make(chan struct{}, 1)
		got := reserveWorkerPairs(context.Background(), handlerSlots, totalSlots, 2)
		if got != 1 {
			t.Fatalf("reserved pairs = %d, want 1", got)
		}
		if len(handlerSlots) != 1 || len(totalSlots) != 1 {
			t.Fatalf("greedy reservation did not roll back: handler=%d total=%d", len(handlerSlots), len(totalSlots))
		}
		releaseWorkerPairs(handlerSlots, totalSlots, got)
		if len(handlerSlots) != 0 || len(totalSlots) != 0 {
			t.Fatalf("released reservations leaked: handler=%d total=%d", len(handlerSlots), len(totalSlots))
		}
	})
}

func TestReceiverOverlapsHandlersWithBoundedSettlementInflight(t *testing.T) {
	source := &fakeReceiveSource{}
	firstSettleStarted := make(chan struct{})
	secondSettleStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	releaseSecond := make(chan struct{})
	thirdReceive := make(chan struct{})
	thirdReceiveCanceled := make(chan struct{})
	var firstReleaseOnce sync.Once
	var secondReleaseOnce sync.Once
	var thirdReceiveOnce sync.Once

	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		switch call {
		case 1:
			return []*Message{source.message(1)}, nil
		case 2:
			<-firstSettleStarted
			return []*Message{source.message(2)}, nil
		default:
			thirdReceiveOnce.Do(func() { close(thirdReceive) })
			<-ctx.Done()
			close(thirdReceiveCanceled)
			return nil, ctx.Err()
		}
	}
	source.settleFn = func(record settleRecord, _ int) error {
		if record.op != "complete" {
			return nil
		}
		switch record.seq {
		case 1:
			close(firstSettleStarted)
			<-releaseFirst
		case 2:
			close(secondSettleStarted)
			<-releaseSecond
		}
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	handled := make(chan int64, 2)
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithConcurrency(1)})
	var runErr error
	runDone := make(chan struct{})
	go func() {
		runErr = receiver.Run(ctx, func(_ context.Context, message *Message) error {
			handled <- message.SequenceNumber
			return nil
		})
		close(runDone)
	}()
	defer func() {
		cancel()
		firstReleaseOnce.Do(func() { close(releaseFirst) })
		secondReleaseOnce.Do(func() { close(releaseSecond) })
		select {
		case <-runDone:
		case <-time.After(2 * time.Second):
			t.Error("Receiver.Run did not exit during test cleanup")
		}
	}()

	waitHandled := func(want int64) {
		t.Helper()
		select {
		case got := <-handled:
			if got != want {
				t.Fatalf("handled sequence = %d, want %d", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("handler %d did not start", want)
		}
	}
	waitHandled(1)
	select {
	case <-firstSettleStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("first settlement did not start")
	}
	// The first Complete remains blocked, but its handler slot is already free.
	waitHandled(2)
	select {
	case <-secondSettleStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("second settlement did not start")
	}
	if receives := source.receiveSnapshot(); len(receives) != 2 {
		t.Fatalf("receive calls while two settlements are in flight = %+v, want 2", receives)
	}
	select {
	case <-thirdReceive:
		t.Fatal("third Receive started while total in-flight capacity was full")
	case <-time.After(150 * time.Millisecond):
	}

	// Releasing one total-in-flight slot permits exactly the next claim wave.
	firstReleaseOnce.Do(func() { close(releaseFirst) })
	select {
	case <-thirdReceive:
	case <-time.After(2 * time.Second):
		t.Fatal("third Receive did not start after settlement released capacity")
	}
	cancel()
	select {
	case <-thirdReceiveCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight Receive did not observe cancellation")
	}
	select {
	case <-runDone:
		t.Fatal("Run returned before the remaining settlement finished")
	case <-time.After(25 * time.Millisecond):
	}
	secondReleaseOnce.Do(func() { close(releaseSecond) })
	select {
	case <-runDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not join settlement after it was released")
	}
	if !errors.Is(runErr, context.Canceled) {
		t.Fatalf("Run error = %v, want context canceled", runErr)
	}
	settles := source.settleSnapshot()
	if len(settles) != 2 || settles[0].seq != 1 || settles[1].seq != 2 {
		t.Fatalf("settlements = %+v, want completed messages 1 and 2", settles)
	}
}

func TestReceiverReleasesHandlerSlotWhenHandlerGoexits(t *testing.T) {
	source := &fakeReceiveSource{}
	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		if call <= 2 {
			return []*Message{source.message(int64(call))}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithConcurrency(1)})
	firstStarted := make(chan struct{})
	secondStarted := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- receiver.Run(ctx, func(_ context.Context, message *Message) error {
			if message.SequenceNumber == 1 {
				close(firstStarted)
				runtime.Goexit()
			}
			close(secondStarted)
			cancel()
			return nil
		})
	}()
	select {
	case <-firstStarted:
	case <-time.After(2 * time.Second):
		cancel()
		<-done
		t.Fatal("first handler did not start")
	}
	select {
	case <-secondStarted:
	case <-time.After(2 * time.Second):
		cancel()
		<-done
		t.Fatal("handler Goexit leaked its reserved slot")
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context canceled", err)
		}
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("Run did not join after handler Goexit")
	}
	settles := source.settleSnapshot()
	if len(settles) != 1 || settles[0].seq != 2 || settles[0].op != "complete" {
		t.Fatalf("settlements = %+v, want only second message completed", settles)
	}
}

func TestReceiverGoexitJoinsAutoRenewBeforeReleasingPipelineSlots(t *testing.T) {
	source := &fakeReceiveSource{}
	renewStarted := make(chan struct{})
	renewCanceled := make(chan struct{})
	allowRenewReturn := make(chan struct{})
	var renewOnce sync.Once
	leaseSource := &deadlineLeaseSource{
		fakeReceiveSource: source,
		renewLeaseFn: func(ctx context.Context, _ *Message) (time.Time, error) {
			renewOnce.Do(func() { close(renewStarted) })
			<-ctx.Done()
			close(renewCanceled)
			<-allowRenewReturn
			return time.Time{}, ctx.Err()
		},
	}
	source.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
		switch call {
		case 1:
			message := source.message(1)
			message.LockedUntil = time.Now().Add(120 * time.Millisecond)
			return []*Message{message}, nil
		case 2:
			message := source.message(2)
			message.LockedUntil = time.Now().Add(time.Hour)
			return []*Message{message}, nil
		default:
			<-ctx.Done()
			return nil, ctx.Err()
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	receiver := newReceiver(leaseSource, "jobs", []ReceiverOption{WithConcurrency(1), WithAutoRenew()})
	secondStarted := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- receiver.Run(ctx, func(_ context.Context, message *Message) error {
			if message.SequenceNumber == 1 {
				select {
				case <-renewStarted:
				case <-time.After(2 * time.Second):
					cancel()
					return errors.New("renew did not start")
				}
				runtime.Goexit()
			}
			close(secondStarted)
			cancel()
			return nil
		})
	}()
	select {
	case <-renewCanceled:
	case <-time.After(2 * time.Second):
		cancel()
		close(allowRenewReturn)
		<-done
		t.Fatal("handler Goexit did not cancel auto-renew")
	}
	select {
	case <-secondStarted:
		cancel()
		close(allowRenewReturn)
		<-done
		t.Fatal("handler Goexit released pipeline capacity before auto-renew joined")
	case <-time.After(100 * time.Millisecond):
	}
	close(allowRenewReturn)
	select {
	case <-secondStarted:
	case <-time.After(2 * time.Second):
		cancel()
		<-done
		t.Fatal("pipeline did not continue after auto-renew exited")
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	settles := source.settleSnapshot()
	if len(settles) != 1 || settles[0].seq != 2 || settles[0].op != "complete" {
		t.Fatalf("settlements = %+v, want only second message completed", settles)
	}
}

func TestReceiverAutoRenewsAndAbandonsHandlerFailure(t *testing.T) {
	source := &fakeReceiveSource{renewed: make(chan struct{}, 1)}
	var returned int32
	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		if atomic.CompareAndSwapInt32(&returned, 0, 1) {
			message := source.message(9)
			// Keep this lifecycle test above the pathological short-lease guard;
			// dedicated coverage below verifies that sub-60ms exact leases fail closed.
			message.LockedUntil = time.Now().Add(120 * time.Millisecond)
			return []*Message{message}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithAutoRenew()})
	err := receiver.Run(ctx, func(context.Context, *Message) error {
		select {
		case <-source.renewed:
		case <-time.After(time.Second):
			t.Error("message was not renewed")
		}
		cancel()
		return errors.New("handler failed")
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
	settles := source.settleSnapshot()
	var renews, abandons, completes int
	for _, record := range settles {
		switch record.op {
		case "renew":
			renews++
		case "abandon":
			abandons++
		case "complete":
			completes++
		}
	}
	if renews == 0 || abandons != 1 || completes != 0 {
		t.Fatalf("settlements = %+v", settles)
	}
	if settles[len(settles)-1].op != "abandon" {
		t.Fatalf("renewal overlapped terminal settlement: %+v", settles)
	}
}

func TestReceiverGatesUnsafeInitialLeaseBeforeHandler(t *testing.T) {
	t.Run("confirmed renewal releases dispatch", func(t *testing.T) {
		base := &fakeReceiveSource{}
		base.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
			if call == 1 {
				message := base.message(41)
				message.LockedUntil = time.Now().Add(leaseDeadlineSafety / 2)
				return []*Message{message}, nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		renewStarted := make(chan struct{})
		allowRenew := make(chan struct{})
		var releaseOnce sync.Once
		releaseRenew := func() { releaseOnce.Do(func() { close(allowRenew) }) }
		defer releaseRenew()
		var renewCalls int32
		source := &deadlineLeaseSource{fakeReceiveSource: base}
		source.renewLeaseFn = func(context.Context, *Message) (time.Time, error) {
			if atomic.AddInt32(&renewCalls, 1) == 1 {
				close(renewStarted)
			}
			<-allowRenew
			return time.Now().Add(time.Minute), nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		handlerStarted := make(chan struct{})
		runDone := make(chan error, 1)
		go func() {
			runDone <- newReceiver(source, "jobs", []ReceiverOption{WithAutoRenew()}).Run(ctx, func(context.Context, *Message) error {
				close(handlerStarted)
				cancel()
				return nil
			})
		}()
		select {
		case <-renewStarted:
		case <-time.After(time.Second):
			releaseRenew()
			cancel()
			<-runDone
			t.Fatal("initial renewal did not start")
		}
		select {
		case <-handlerStarted:
			releaseRenew()
			cancel()
			<-runDone
			t.Fatal("handler started before the initial lease was confirmed")
		case <-time.After(100 * time.Millisecond):
		}
		releaseRenew()
		select {
		case <-handlerStarted:
		case <-time.After(time.Second):
			cancel()
			<-runDone
			t.Fatal("handler did not start after the initial lease was confirmed")
		}
		if err := <-runDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
		if got := atomic.LoadInt32(&renewCalls); got != 1 {
			t.Fatalf("renew calls = %d, want 1", got)
		}
		settles := base.settleSnapshot()
		if len(settles) != 1 || settles[0].op != "complete" || settles[0].seq != 41 {
			t.Fatalf("settlements = %+v, want confirmed message completed", settles)
		}
	})

	t.Run("failed renewal never dispatches", func(t *testing.T) {
		base := &fakeReceiveSource{}
		base.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
			if call == 1 {
				message := base.message(42)
				message.LockedUntil = time.Now().Add(-time.Millisecond)
				return []*Message{message}, nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		renewStarted := make(chan struct{})
		allowRenew := make(chan struct{})
		var releaseOnce sync.Once
		releaseRenew := func() { releaseOnce.Do(func() { close(allowRenew) }) }
		defer releaseRenew()
		var renewCalls int32
		source := &deadlineLeaseSource{fakeReceiveSource: base}
		source.renewLeaseFn = func(context.Context, *Message) (time.Time, error) {
			atomic.AddInt32(&renewCalls, 1)
			close(renewStarted)
			<-allowRenew
			return time.Time{}, ErrLockLost
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var observed int32
		var handlerCalls int32
		runDone := make(chan error, 1)
		receiver := newReceiver(source, "jobs", []ReceiverOption{
			WithAutoRenew(),
			WithErrorHandler(func(err error) {
				if !errors.Is(err, ErrLockLost) {
					t.Errorf("error notification = %v, want ErrLockLost", err)
				}
				atomic.AddInt32(&observed, 1)
				cancel()
			}),
		})
		go func() {
			runDone <- receiver.Run(ctx, func(context.Context, *Message) error {
				atomic.AddInt32(&handlerCalls, 1)
				return nil
			})
		}()
		select {
		case <-renewStarted:
		case <-time.After(time.Second):
			releaseRenew()
			cancel()
			<-runDone
			t.Fatal("initial renewal did not start")
		}
		if got := atomic.LoadInt32(&handlerCalls); got != 0 {
			t.Fatalf("handler calls before renewal result = %d, want 0", got)
		}
		releaseRenew()
		if err := <-runDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
		if got := atomic.LoadInt32(&renewCalls); got != 1 {
			t.Fatalf("renew calls = %d, want 1", got)
		}
		if got := atomic.LoadInt32(&observed); got != 1 {
			t.Fatalf("error notifications = %d, want 1", got)
		}
		if got := atomic.LoadInt32(&handlerCalls); got != 0 {
			t.Fatalf("handler calls = %d, want 0 after lost lease", got)
		}
		if settles := base.settleSnapshot(); len(settles) != 0 {
			t.Fatalf("settlements = %+v, want none after lost lease", settles)
		}
	})

	t.Run("cancellation while confirming never dispatches", func(t *testing.T) {
		base := &fakeReceiveSource{}
		base.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
			if call == 1 {
				message := base.message(44)
				message.LockedUntil = time.Now().Add(-time.Millisecond)
				return []*Message{message}, nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		renewStarted := make(chan struct{})
		allowRenew := make(chan struct{})
		source := &deadlineLeaseSource{fakeReceiveSource: base}
		source.renewLeaseFn = func(context.Context, *Message) (time.Time, error) {
			close(renewStarted)
			<-allowRenew
			// Model a response that raced cancellation and still decoded as success.
			return time.Now().Add(time.Minute), nil
		}
		ctx, cancel := context.WithCancel(context.Background())
		var handlerCalls int32
		runDone := make(chan error, 1)
		go func() {
			runDone <- newReceiver(source, "jobs", []ReceiverOption{WithAutoRenew()}).Run(ctx, func(context.Context, *Message) error {
				atomic.AddInt32(&handlerCalls, 1)
				return nil
			})
		}()
		select {
		case <-renewStarted:
		case <-time.After(time.Second):
			cancel()
			close(allowRenew)
			<-runDone
			t.Fatal("initial renewal did not start")
		}
		cancel()
		close(allowRenew)
		if err := <-runDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
		if got := atomic.LoadInt32(&handlerCalls); got != 0 {
			t.Fatalf("handler calls = %d, want 0 after cancellation", got)
		}
		if settles := base.settleSnapshot(); len(settles) != 0 {
			t.Fatalf("settlements = %+v, want none after cancellation", settles)
		}
	})

	t.Run("legacy renewal without a deadline releases dispatch", func(t *testing.T) {
		source := &fakeReceiveSource{}
		source.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
			if call == 1 {
				message := source.message(45)
				message.LockedUntil = time.Now().Add(-time.Millisecond)
				return []*Message{message}, nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var observed int32
		var handlerCalls int32
		err := newReceiver(source, "jobs", []ReceiverOption{
			WithAutoRenew(),
			WithErrorHandler(func(error) { atomic.AddInt32(&observed, 1) }),
		}).Run(ctx, func(context.Context, *Message) error {
			atomic.AddInt32(&handlerCalls, 1)
			cancel()
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
		if got := atomic.LoadInt32(&observed); got != 0 {
			t.Fatalf("error notifications = %d, want 0", got)
		}
		if got := atomic.LoadInt32(&handlerCalls); got != 1 {
			t.Fatalf("handler calls = %d, want 1 after confirmed legacy Renew", got)
		}
		settles := source.settleSnapshot()
		if len(settles) != 2 || settles[0].op != "renew" || settles[1].op != "complete" {
			t.Fatalf("operations = %+v, want legacy Renew then Complete", settles)
		}
	})

	t.Run("usable lease starts without renewal", func(t *testing.T) {
		base := &fakeReceiveSource{}
		base.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
			if call == 1 {
				message := base.message(43)
				message.LockedUntil = time.Now().Add(time.Hour)
				return []*Message{message}, nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		var renewCalls int32
		source := &deadlineLeaseSource{fakeReceiveSource: base}
		source.renewLeaseFn = func(context.Context, *Message) (time.Time, error) {
			atomic.AddInt32(&renewCalls, 1)
			return time.Now().Add(time.Hour), nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		err := newReceiver(source, "jobs", []ReceiverOption{WithAutoRenew()}).Run(ctx, func(context.Context, *Message) error {
			cancel()
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
		if got := atomic.LoadInt32(&renewCalls); got != 0 {
			t.Fatalf("renew calls = %d, want no dispatch-gate request for a usable lease", got)
		}
	})
}

func TestReceiverAutoRenewUsesConfirmedLeaseWhenClientClockIsAhead(t *testing.T) {
	tests := []struct {
		name         string
		lostResponse bool
		wantReceives int
	}{
		{name: "first response", wantReceives: 1},
		{name: "replayed response", lostResponse: true, wantReceives: 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			base := &fakeReceiveSource{}
			base.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
				if test.lostResponse && call == 1 {
					return nil, errors.New("lost receive response")
				}
				if call == test.wantReceives {
					message := base.message(46)
					// Model a client clock two seconds ahead of a broker whose
					// lock duration is one second.
					message.LockedUntil = time.Now().Add(-time.Second)
					return []*Message{message}, nil
				}
				<-ctx.Done()
				return nil, ctx.Err()
			}
			var renewCalls int32
			renewedAfterDispatch := make(chan struct{})
			source := &deadlineLeaseSource{fakeReceiveSource: base}
			source.renewalLeaseFn = func(context.Context, *Message) (renewalLease, error) {
				if atomic.AddInt32(&renewCalls, 1) == 2 {
					close(renewedAfterDispatch)
				}
				// Renewal committed at the broker, but its absolute deadline
				// remains in the past according to the client's fast clock.
				return renewalLease{deadline: time.Now().Add(-time.Second), clockResolution: time.Second}, nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			var handlerCalls int32
			var observed int32
			receiver := newReceiver(source, "jobs", []ReceiverOption{
				WithAutoRenew(),
				WithErrorHandler(func(error) {
					atomic.AddInt32(&observed, 1)
					cancel()
				}),
			})
			err := receiver.Run(ctx, func(context.Context, *Message) error {
				atomic.AddInt32(&handlerCalls, 1)
				select {
				case <-renewedAfterDispatch:
				case <-time.After(time.Second):
					t.Error("confirmed skewed lease was not renewed again")
				}
				cancel()
				return nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error = %v, want context.Canceled", err)
			}
			if got := atomic.LoadInt32(&handlerCalls); got != 1 {
				t.Fatalf("handler calls = %d, want 1", got)
			}
			if got := atomic.LoadInt32(&renewCalls); got < 2 {
				t.Fatalf("renew calls = %d, want initial confirmation plus one managed renewal", got)
			}
			if got := atomic.LoadInt32(&observed); got != 0 {
				t.Fatalf("error notifications = %d, want 0", got)
			}
			if got := len(base.receiveSnapshot()); got != test.wantReceives {
				t.Fatalf("receive calls = %d, want %d", got, test.wantReceives)
			}
			settles := base.settleSnapshot()
			if len(settles) != 1 || settles[0].op != "complete" || settles[0].seq != 46 {
				t.Fatalf("settlements = %+v, want confirmed message completed", settles)
			}
		})
	}
}

func TestReceiverUntrustedLeaseAllowsNetworkRTTAboveCadence(t *testing.T) {
	base := &fakeReceiveSource{}
	message := base.message(52)
	message.LockedUntil = time.Now().Add(-time.Second)
	var renewCalls int32
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewalLeaseFn = func(ctx context.Context, _ *Message) (renewalLease, error) {
		atomic.AddInt32(&renewCalls, 1)
		timer := time.NewTimer(150 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return renewalLease{}, ctx.Err()
		case <-timer.C:
			// The broker renews successfully, but its absolute deadline remains
			// unusable according to the client's fast wall clock.
			return renewalLease{deadline: time.Now().Add(-time.Second), clockResolution: time.Second}, nil
		}
	}
	var observed int32
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(error) { atomic.AddInt32(&observed, 1) }),
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handlerCompleted := make(chan struct{})
	receiver.process(ctx, message, func(handlerCtx context.Context, _ *Message) error {
		timer := time.NewTimer(500 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-handlerCtx.Done():
			return handlerCtx.Err()
		case <-timer.C:
			close(handlerCompleted)
			return nil
		}
	}, func(error) { t.Error("transient skew renewal must not stop the receiver") })

	select {
	case <-handlerCompleted:
	default:
		t.Fatal("ordinary network RTT canceled the handler")
	}
	if got := atomic.LoadInt32(&renewCalls); got < 2 {
		t.Fatalf("renew calls = %d, want initial confirmation plus managed renewal", got)
	}
	if got := atomic.LoadInt32(&observed); got != 0 {
		t.Fatalf("error notifications = %d, want 0", got)
	}
	settles := base.settleSnapshot()
	if len(settles) != 1 || settles[0].op != "complete" || settles[0].seq != 52 {
		t.Fatalf("settlements = %+v, want completed message", settles)
	}
}

func TestReceiverUntrustedLeaseRenewalDoesNotSpin(t *testing.T) {
	base := &fakeReceiveSource{}
	message := base.message(54)
	message.LockedUntil = time.Now().Add(-time.Second)
	var renewCalls int32
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewalLeaseFn = func(context.Context, *Message) (renewalLease, error) {
		atomic.AddInt32(&renewCalls, 1)
		return renewalLease{deadline: time.Now().Add(-time.Second), clockResolution: time.Second}, nil
	}
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithAutoRenew()})
	receiver.process(context.Background(), message, func(context.Context, *Message) error {
		time.Sleep(800 * time.Millisecond)
		return nil
	}, func(error) { t.Error("untrusted renewal must not stop the receiver") })
	if got := atomic.LoadInt32(&renewCalls); got < 2 || got > 4 {
		t.Fatalf("renew calls = %d, want initial confirmation and at most three paced renewals", got)
	}
	settles := base.settleSnapshot()
	if len(settles) != 1 || settles[0].op != "complete" {
		t.Fatalf("settlements = %+v, want completion", settles)
	}
}

func TestReceiverSubsecondTrustedLeaseRenewsBeforeDeadline(t *testing.T) {
	for _, mode := range []string{"healthy", "single_renewal_negative_control", "expired_response_negative_control"} {
		t.Run(mode, func(t *testing.T) {
			var renewCalls, receiveCalls, lateRenewals, expiredFaults, successfulCompletes int32
			var mu sync.Mutex
			var lockedUntil time.Time
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				now := time.Now()
				w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(now.UnixNano()/int64(time.Millisecond), 10))
				switch req.URL.Path {
				case wire.PathReceive:
					if atomic.AddInt32(&receiveCalls, 1) > 1 {
						<-req.Context().Done()
						return
					}
					mu.Lock()
					lockedUntil = now.Add(120 * time.Millisecond)
					deadline := lockedUntil
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{Messages: []wire.Message{{SeqNumber: 55, LockToken: "lock-55", LockedUntilMs: deadline.UnixNano() / int64(time.Millisecond)}}})
				case wire.PathRenewBatch:
					atomic.AddInt32(&renewCalls, 1)
					mu.Lock()
					if !now.Before(lockedUntil) {
						atomic.AddInt32(&lateRenewals, 1)
						mu.Unlock()
						w.WriteHeader(http.StatusConflict)
						_, _ = w.Write([]byte(`{"code":"lock_lost","message":"lease expired"}`))
						return
					}
					if mode == "expired_response_negative_control" {
						remaining := time.Until(lockedUntil)
						mu.Unlock()
						atomic.AddInt32(&expiredFaults, 1)
						// This response crosses the real lease horizon and must not
						// satisfy the confirmation oracle. Keep fixture cleanup bounded
						// even if a disconnected POST's context is not observed yet.
						timer := time.NewTimer(remaining + 20*time.Millisecond)
						defer timer.Stop()
						select {
						case <-req.Context().Done():
						case <-timer.C:
							w.WriteHeader(http.StatusConflict)
							_, _ = w.Write([]byte(`{"code":"lock_lost","message":"lease expired"}`))
						}
						return
					}
					lockedUntil = now.Add(120 * time.Millisecond)
					deadline := lockedUntil
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(wire.RenewBatchResponse{Results: []wire.SettleItemResult{{SeqNumber: 55, Ok: true, LockedUntilMs: deadline.UnixNano() / int64(time.Millisecond)}}})
				case wire.PathComplete:
					mu.Lock()
					valid := now.Before(lockedUntil)
					mu.Unlock()
					if !valid {
						w.WriteHeader(http.StatusConflict)
						_, _ = w.Write([]byte(`{"code":"lock_lost","message":"lease expired before Complete"}`))
						return
					}
					if err := json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true}); err == nil {
						atomic.AddInt32(&successfulCompletes, 1)
					}
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			client, err := Open(context.Background(), server.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			source := &confirmedSubsecondClient{Client: client, twoAccepted: make(chan struct{}), single: mode == "single_renewal_negative_control"}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var observed int32
			receiver := newReceiver(source, "jobs", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
				atomic.AddInt32(&observed, 1)
				if mode == "healthy" {
					t.Errorf("short trusted lease renewal: %v", err)
				}
			})})
			accepted := false
			err = receiver.Run(ctx, func(handlerCtx context.Context, _ *Message) error {
				watchdog := time.NewTimer(2 * time.Second)
				defer watchdog.Stop()
				select {
				case <-source.twoAccepted:
					accepted = true
				case <-handlerCtx.Done():
				case <-watchdog.C:
					t.Error("independent confirmation watchdog expired")
				}
				cancel()
				return nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error=%v,want context.Canceled", err)
			}
			if mode != "healthy" {
				if atomic.LoadInt32(&successfulCompletes) != 0 {
					t.Fatal("negative control completed an unconfirmed delivery")
				}
				if accepted || atomic.LoadInt32(&source.confirmed) >= 2 {
					t.Fatal("negative control satisfied the confirmed-renewal oracle")
				}
				if atomic.LoadInt32(&observed) == 0 {
					t.Fatal("unsafe renewal failed without a lease-loss diagnostic")
				}
				if mode == "single_renewal_negative_control" && atomic.LoadInt32(&source.faultHits) != 1 {
					t.Fatal("one-shot renewal fault was not exercised")
				}
				if mode == "expired_response_negative_control" && atomic.LoadInt32(&expiredFaults) != 1 {
					t.Fatal("expired-response fault was not exercised")
				}
				return
			}
			if atomic.LoadInt32(&successfulCompletes) != 1 {
				t.Fatal("healthy delivery did not complete exactly once within its lease")
			}
			if !accepted || atomic.LoadInt32(&source.confirmed) != 2 {
				t.Fatal("Receiver did not accept two successful lease confirmations")
			}
			if got := atomic.LoadInt32(&renewCalls); got != 2 {
				t.Fatalf("renew calls=%d,want two confirmed bounded renewals for a real 120ms lease", got)
			}
			if atomic.LoadInt32(&lateRenewals) != 0 {
				t.Fatal("renewal arrived outside the previously confirmed lease horizon")
			}
			if atomic.LoadInt32(&observed) != 0 {
				t.Fatal("healthy subsecond lease reported an error")
			}
		})
	}
}

func TestReceiverBoundsInitialRenewalAttempt(t *testing.T) {
	base := &fakeReceiveSource{}
	message := base.message(53)
	message.LockedUntil = time.Now().Add(-time.Second)
	renewCanceled := make(chan struct{})
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewLeaseFn = func(ctx context.Context, _ *Message) (time.Time, error) {
		<-ctx.Done()
		close(renewCanceled)
		return time.Time{}, ctx.Err()
	}
	observed := make(chan error, 1)
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) { observed <- err }),
	})
	receiver.renewAttemptTimeout = 50 * time.Millisecond
	var handlerCalls int32
	done := make(chan struct{})
	go func() {
		receiver.process(context.Background(), message, func(context.Context, *Message) error {
			atomic.AddInt32(&handlerCalls, 1)
			return nil
		}, func(error) { t.Error("initial renewal timeout must not stop the receiver") })
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("initial renewal outlived its watchdog")
	}
	select {
	case <-renewCanceled:
	default:
		t.Fatal("initial renewal context was not canceled")
	}
	if got := atomic.LoadInt32(&handlerCalls); got != 0 {
		t.Fatalf("handler calls = %d, want 0", got)
	}
	select {
	case err := <-observed:
		if !errors.Is(err, ErrLockLost) {
			t.Fatalf("error notification = %v, want ErrLockLost", err)
		}
	default:
		t.Fatal("initial renewal timeout was not reported")
	}
}

func TestReceiverReplayInitialRenewalUsesMappedLeaseBudget(t *testing.T) {
	base := &fakeReceiveSource{}
	message := base.message(56)
	message.LockedUntil = time.Now().Add(10 * time.Second)
	message.localLeaseDeadline = time.Now().Add(10 * time.Second)
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewLeaseFn = func(ctx context.Context, _ *Message) (time.Time, error) {
		timer := time.NewTimer(1100 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		case <-timer.C:
			return time.Now().Add(10 * time.Second), nil
		}
	}
	receiver := newReceiver(source, "jobs", nil)
	var handlerCalls int32
	receiver.processWithHandlerRelease(context.Background(), message, func(context.Context, *Message) error {
		atomic.AddInt32(&handlerCalls, 1)
		return nil
	}, func() {}, func(error) { t.Error("successful replay fence must not stop the receiver") }, true)
	if got := atomic.LoadInt32(&handlerCalls); got != 1 {
		t.Fatalf("handler calls = %d, want 1 after slow replay fence", got)
	}
	settles := base.settleSnapshot()
	if len(settles) != 1 || settles[0].op != "complete" {
		t.Fatalf("settlements = %+v, want completion", settles)
	}
}

func TestReceiverCapsMappedInitialRenewalBudget(t *testing.T) {
	receiver := newReceiver(&fakeReceiveSource{}, "jobs", nil)
	ctx, cancel := receiver.initialRenewalAttemptContext(context.Background(), time.Now().Add(time.Hour))
	defer cancel()
	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("initial renewal context has no deadline")
	}
	remaining := time.Until(deadline)
	if remaining < maxInitialRenewAttemptTimeout-100*time.Millisecond || remaining > maxInitialRenewAttemptTimeout {
		t.Fatalf("initial renewal budget = %s, want at most %s", remaining, maxInitialRenewAttemptTimeout)
	}
}

func TestReceiverLongPollLowerBoundStillAllowsInitialRenewal(t *testing.T) {
	base := &fakeReceiveSource{}
	message := base.message(60)
	message.localLeaseDeadline = time.Now().Add(-time.Millisecond)
	// The complete long-poll RTT is charged against the lease. A message that
	// arrived near the end of an 8s wait with a fresh 5s broker lock can therefore
	// have an already-expired conservative lower bound on receipt.
	message.LockedUntil = time.Now().Add(5 * time.Second)
	message.leaseResponseRTT = 8 * time.Second
	message.leaseClockResolution = time.Millisecond
	var renewCalls int32
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewalLeaseFn = func(ctx context.Context, _ *Message) (renewalLease, error) {
		atomic.AddInt32(&renewCalls, 1)
		if err := ctx.Err(); err != nil {
			return renewalLease{}, fmt.Errorf("initial renewal was canceled before dispatch: %v", err)
		}
		return renewalLease{deadline: time.Now().Add(5 * time.Second), clockResolution: time.Millisecond}, nil
	}
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) { t.Errorf("initial renewal diagnostic = %v", err) }),
	})
	receiver.renewAttemptTimeout = 200 * time.Millisecond
	var handlerCalls int32
	receiver.process(context.Background(), message, func(context.Context, *Message) error {
		atomic.AddInt32(&handlerCalls, 1)
		return nil
	}, func(error) { t.Error("bounded long-poll confirmation must remain message-scoped") })
	if got := atomic.LoadInt32(&renewCalls); got != 1 {
		t.Fatalf("renew calls = %d, want one bounded initial confirmation", got)
	}
	if got := atomic.LoadInt32(&handlerCalls); got != 1 {
		t.Fatalf("handler calls = %d, want one after confirmed fresh broker lease", got)
	}
	settles := base.settleSnapshot()
	if len(settles) != 1 || settles[0].op != "complete" {
		t.Fatalf("settlements = %+v, want completion", settles)
	}
}

func TestReceiverMappedHighRTTRenewalCannotOutliveLeaseHorizon(t *testing.T) {
	base := &fakeReceiveSource{}
	message := base.message(57)
	message.localLeaseDeadline = time.Now().Add(250 * time.Millisecond)
	message.LockedUntil = message.localLeaseDeadline
	message.leaseResponseRTT = 200 * time.Millisecond
	message.leaseClockResolution = time.Millisecond
	renewCanceled := make(chan struct{})
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewLeaseFn = func(ctx context.Context, _ *Message) (time.Time, error) {
		<-ctx.Done()
		close(renewCanceled)
		return time.Time{}, ctx.Err()
	}
	observed := make(chan error, 1)
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) { observed <- err }),
	})
	started := time.Now()
	var handlerCalls int32
	receiver.process(context.Background(), message, func(context.Context, *Message) error {
		atomic.AddInt32(&handlerCalls, 1)
		return nil
	}, func(error) { t.Error("lease loss must remain message-scoped") })
	elapsed := time.Since(started)
	if elapsed > 500*time.Millisecond {
		t.Fatalf("mapped renewal ran for %s, want the 250ms lease horizon rather than the 1s fallback", elapsed)
	}
	select {
	case <-renewCanceled:
	default:
		t.Fatal("mapped renewal context was not canceled at the lease horizon")
	}
	if got := atomic.LoadInt32(&handlerCalls); got != 0 {
		t.Fatalf("handler calls = %d, want none before initial confirmation", got)
	}
	select {
	case err := <-observed:
		if !errors.Is(err, ErrLockLost) {
			t.Fatalf("diagnostic = %v, want ErrLockLost", err)
		}
	default:
		t.Fatal("lease horizon exhaustion was not reported")
	}
}

func TestReceiverConfirmsMeasuredHighRTTLeaseBeforeDispatch(t *testing.T) {
	base := &fakeReceiveSource{}
	message := base.message(59)
	message.localLeaseDeadline = time.Now().Add(600 * time.Millisecond)
	message.LockedUntil = message.localLeaseDeadline
	message.leaseResponseRTT = 400 * time.Millisecond
	message.leaseClockResolution = time.Millisecond
	var renewCalls int32
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewLeaseFn = func(ctx context.Context, _ *Message) (time.Time, error) {
		call := atomic.AddInt32(&renewCalls, 1)
		wait := 400 * time.Millisecond
		if call > 1 {
			// Healthy follow-up renewal during normal settlement handoff: long
			// enough that the synchronous handler has already closed stopHandlingRenew
			// (preventing a zero-delay hot-spin) while well within the 590ms watchdog.
			wait = 100 * time.Millisecond
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		case <-timer.C:
			return time.Now().Add(600 * time.Millisecond), nil
		}
	}
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) { t.Errorf("high-RTT confirmation failed: %v", err) }),
	})
	var handlerCalls int32
	receiver.process(context.Background(), message, func(context.Context, *Message) error {
		atomic.AddInt32(&handlerCalls, 1)
		return nil
	}, func(error) { t.Error("high-RTT confirmation must remain message-scoped") })
	if got := atomic.LoadInt32(&handlerCalls); got != 1 {
		t.Fatalf("handler calls = %d, want one after early confirmation", got)
	}
	if got := atomic.LoadInt32(&renewCalls); got < 1 || got > 2 {
		t.Fatalf("renew calls = %d, want initial confirmation and at most one canceled background attempt", got)
	}
	settles := base.settleSnapshot()
	if len(settles) != 1 || settles[0].op != "complete" {
		t.Fatalf("settlements = %+v, want completion", settles)
	}
}

// A healthy, instantly-returning renewal of a realistic (1s, the broker's
// minimum explicit lock duration) lease must be paced at a fraction of the lease
// instead of being re-issued back to back. Each renewal is a write on the
// broker's single remote writer, so a request storm here would amplify load
// exactly when a slow handler needs the lease most.
func TestReceiverRenewalCadenceIsPacedForHealthyShortLease(t *testing.T) {
	const (
		lease   = time.Second
		runtime = 1500 * time.Millisecond
	)
	base := &fakeReceiveSource{}
	message := base.message(61)
	message.localLeaseDeadline = time.Now().Add(lease)
	message.LockedUntil = message.localLeaseDeadline
	message.leaseResponseRTT = 20 * time.Millisecond
	message.leaseClockResolution = time.Millisecond
	var renewCalls int32
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewLeaseFn = func(context.Context, *Message) (time.Time, error) {
		atomic.AddInt32(&renewCalls, 1)
		return time.Now().Add(lease), nil
	}
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) { t.Errorf("unexpected receiver error: %v", err) }),
	})
	receiver.process(context.Background(), message, func(ctx context.Context, _ *Message) error {
		select {
		case <-time.After(runtime):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, func(error) { t.Error("healthy renewal must not fail the receiver") })

	got := atomic.LoadInt32(&renewCalls)
	// Renewal fires near one third of the lease (about 330ms), so a 1.5s handler
	// needs roughly 4-6 calls including the handoff. Anything near the tens means
	// the loop is no longer paced by the lease.
	if got < 2 || got > 12 {
		t.Fatalf("renew calls = %d over %v with a %v lease, want a paced 2..12", got, runtime, lease)
	}
	settles := base.settleSnapshot()
	if len(settles) != 1 || settles[0].op != "complete" {
		t.Fatalf("settlements = %+v, want exactly one completion", settles)
	}
}

// Under a realistic 1.5s lease and a measured high-RTT jitter spike (~760ms),
// remaining lease drops below 2*RTT+headroom so autoRenewInterval returns 0.
// Because real HTTP transports measure actual RPC duration as responseRTT, the
// loop stays self-throttled at <= 1/RTT during the spike and immediately
// returns to paced ~1/3-lease cadence once RTT recovers (instead of staying
// stuck at delay==0).
func TestReceiverRenewalCadenceBoundsHighRTTJitterAndRecovers(t *testing.T) {
	const (
		lease       = 1500 * time.Millisecond
		spikeRemain = 1100 * time.Millisecond
		spikeRTT    = 760 * time.Millisecond
		calmRTT     = 15 * time.Millisecond
		runtime     = 3000 * time.Millisecond
	)
	base := &fakeReceiveSource{}
	message := base.message(62)
	message.localLeaseDeadline = time.Now().Add(lease)
	message.LockedUntil = message.localLeaseDeadline
	message.leaseResponseRTT = calmRTT
	message.leaseClockResolution = time.Millisecond
	var callsMu sync.Mutex
	var starts []time.Time
	var ends []time.Time
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewalLeaseFn = func(ctx context.Context, _ *Message) (renewalLease, error) {
		started := time.Now()
		callsMu.Lock()
		call := len(starts) + 1
		starts = append(starts, started)
		callsMu.Unlock()
		wait := calmRTT
		if call <= 2 {
			wait = spikeRTT
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return renewalLease{}, ctx.Err()
		case <-timer.C:
		}
		finished := time.Now()
		callsMu.Lock()
		ends = append(ends, finished)
		callsMu.Unlock()
		deadline := started.Add(lease)
		if call <= 2 {
			deadline = finished.Add(spikeRemain)
		}
		return renewalLease{
			deadline:        deadline,
			responseRTT:     finished.Sub(started),
			clockResolution: time.Millisecond,
		}, nil
	}
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) { t.Errorf("unexpected receiver error: %v", err) }),
	})
	receiver.process(context.Background(), message, func(ctx context.Context, _ *Message) error {
		select {
		case <-time.After(runtime):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, func(error) { t.Error("jitter recovery renewal must not fail the receiver") })

	callsMu.Lock()
	gotStarts := append([]time.Time(nil), starts...)
	gotEnds := append([]time.Time(nil), ends...)
	callsMu.Unlock()
	if len(gotStarts) < 4 || len(gotStarts) > 8 {
		t.Fatalf("renew calls = %d over %v across 760ms spike + 15ms recovery, want bounded 4..8", len(gotStarts), runtime)
	}
	if len(gotEnds) >= 3 && len(gotStarts) >= 4 {
		if gap := gotStarts[3].Sub(gotEnds[2]); gap < 200*time.Millisecond {
			t.Fatalf("post-recovery renewal gap = %v after calm 15ms call, want paced >= 200ms", gap)
		}
	}
	settles := base.settleSnapshot()
	if len(settles) != 1 || settles[0].op != "complete" {
		t.Fatalf("settlements = %+v, want exactly one completion", settles)
	}
}

func TestReceiverFailsClosedInsteadOfHotLoopingOnPathologicalExactLease(t *testing.T) {
	tests := []struct {
		name      string
		remaining time.Duration
	}{
		{name: "below minimum interval", remaining: 45 * time.Millisecond},
		{name: "inside safety window", remaining: time.Millisecond},
		{name: "already expired", remaining: -time.Millisecond},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			base := &fakeReceiveSource{}
			message := base.message(58)
			message.localLeaseDeadline = time.Now().Add(200 * time.Millisecond)
			message.LockedUntil = message.localLeaseDeadline
			message.leaseResponseRTT = 100 * time.Millisecond
			message.leaseClockResolution = time.Millisecond
			var renewCalls int32
			source := &deadlineLeaseSource{fakeReceiveSource: base}
			source.renewLeaseFn = func(context.Context, *Message) (time.Time, error) {
				atomic.AddInt32(&renewCalls, 1)
				return time.Now().Add(test.remaining), nil
			}
			observed := make(chan error, 1)
			receiver := newReceiver(source, "jobs", []ReceiverOption{
				WithAutoRenew(),
				WithErrorHandler(func(err error) { observed <- err }),
			})
			var handlerCalls int32
			receiver.process(context.Background(), message, func(context.Context, *Message) error {
				atomic.AddInt32(&handlerCalls, 1)
				return nil
			}, func(error) { t.Error("pathological lease must remain message-scoped") })
			if got := atomic.LoadInt32(&renewCalls); got != 1 {
				t.Fatalf("renew calls = %d, want one confirmation rather than a hot loop", got)
			}
			if got := atomic.LoadInt32(&handlerCalls); got != 0 {
				t.Fatalf("handler calls = %d, want fail-closed before dispatch", got)
			}
			select {
			case err := <-observed:
				if !errors.Is(err, ErrLockLost) {
					t.Fatalf("diagnostic = %v, want ErrLockLost", err)
				}
			default:
				t.Fatal("pathological lease was not reported")
			}
		})
	}
}

func TestReceiverUsesServerTimeForSkewedLeaseCadence(t *testing.T) {
	tests := []struct {
		name      string
		setHeader func(http.Header, time.Time)
	}{
		{
			name: "millisecond broker header",
			setHeader: func(header http.Header, serverNow time.Time) {
				header.Set(wire.ServerTimeHeader, strconv.FormatInt(serverNow.UnixNano()/int64(time.Millisecond), 10))
			},
		},
		{
			name: "legacy HTTP Date",
			setHeader: func(header http.Header, serverNow time.Time) {
				header.Set("Date", serverNow.UTC().Format(http.TimeFormat))
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var renewCalls int32
			var receiveCalls int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				serverNow := time.Now().Add(-30 * time.Second)
				test.setHeader(w.Header(), serverNow)
				switch req.URL.Path {
				case wire.PathReceive:
					if atomic.AddInt32(&receiveCalls, 1) > 1 {
						<-req.Context().Done()
						return
					}
					_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{Messages: []wire.Message{{
						SeqNumber: 1, LockToken: "lock-1",
						// This is only 20ms ahead on the local wall clock, but about
						// 30s ahead according to the broker clock in the response.
						LockedUntilMs: time.Now().Add(20*time.Millisecond).UnixNano() / int64(time.Millisecond),
					}}})
				case wire.PathRenewBatch:
					atomic.AddInt32(&renewCalls, 1)
					_ = json.NewEncoder(w).Encode(wire.RenewBatchResponse{Results: []wire.SettleItemResult{{
						SeqNumber: 1, Ok: true,
						LockedUntilMs: time.Now().Add(20*time.Millisecond).UnixNano() / int64(time.Millisecond),
					}}})
				case wire.PathComplete:
					_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			client, err := Open(context.Background(), server.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			ctx, cancel := context.WithCancel(context.Background())
			receiver := client.Receiver("jobs", WithAutoRenew())
			err = receiver.Run(ctx, func(context.Context, *Message) error {
				time.Sleep(500 * time.Millisecond)
				cancel()
				return nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error = %v, want context.Canceled", err)
			}
			if got := atomic.LoadInt32(&renewCalls); got != 0 {
				t.Fatalf("RenewBatch calls = %d, want 0 with server-relative lease", got)
			}
		})
	}
}

func TestReceiverDateFallbackSurvivesShortLeaseAndMeasuredRTT(t *testing.T) {
	const responseDelay = 150 * time.Millisecond
	var sequence int64
	var renewCalls int32
	var completeCalls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case wire.PathReceive:
			time.Sleep(responseDelay)
			serverNow := time.Now().Add(-2 * time.Second)
			w.Header().Set("Date", serverNow.UTC().Format(http.TimeFormat))
			seq := atomic.AddInt64(&sequence, 1)
			_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{Messages: []wire.Message{{
				SeqNumber: seq, LockToken: fmt.Sprintf("lock-%d", seq),
				LockedUntilMs: serverNow.Add(time.Second).UnixNano() / int64(time.Millisecond),
			}}})
		case wire.PathRenewBatch:
			var request wire.RenewBatchRequest
			if err := json.NewDecoder(req.Body).Decode(&request); err != nil || len(request.Messages) != 1 {
				t.Errorf("RenewBatch request = %+v, err %v", request, err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			time.Sleep(responseDelay)
			serverNow := time.Now().Add(-2 * time.Second)
			w.Header().Set("Date", serverNow.UTC().Format(http.TimeFormat))
			atomic.AddInt32(&renewCalls, 1)
			_ = json.NewEncoder(w).Encode(wire.RenewBatchResponse{Results: []wire.SettleItemResult{{
				SeqNumber: request.Messages[0].SeqNumber, Ok: true,
				LockedUntilMs: serverNow.Add(time.Second).UnixNano() / int64(time.Millisecond),
			}}})
		case wire.PathComplete:
			atomic.AddInt32(&completeCalls, 1)
			_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client, err := Open(context.Background(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	receiver := newReceiver(client, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) { t.Errorf("receiver diagnostic = %v", err) }),
	})
	for i := 0; i < 5; i++ {
		messages, err := client.Receive(context.Background(), "jobs")
		if err != nil {
			t.Fatalf("Receive run %d: %v", i, err)
		}
		if len(messages) != 1 || messages[0].leaseClockResolution != time.Second {
			t.Fatalf("Receive run %d messages = %+v, want one Date-mapped lease", i, messages)
		}
		receiver.process(context.Background(), messages[0], func(context.Context, *Message) error {
			time.Sleep(500 * time.Millisecond)
			return nil
		}, func(err error) { t.Errorf("fatal receiver error on run %d: %v", i, err) })
	}
	if got := atomic.LoadInt32(&completeCalls); got != 5 {
		t.Fatalf("Complete calls = %d, want 5", got)
	}
	if got := atomic.LoadInt32(&renewCalls); got < 5 {
		t.Fatalf("RenewBatch calls = %d, want at least one confirmation per run", got)
	}
}

func TestReceiverMissingTimeHeadersUseUntrustedCadenceAcrossFastBrokerClock(t *testing.T) {
	const responseDelay = 20 * time.Millisecond
	var renewCalls int32
	var completeCalls int32
	secondRenew := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		// A present nil Date entry suppresses net/http's automatic Date header.
		// Simulate a proxy that strips both the broker time header and HTTP Date.
		w.Header()["Date"] = nil
		serverNow := time.Now().Add(100 * time.Second)
		switch req.URL.Path {
		case wire.PathReceive:
			time.Sleep(responseDelay)
			_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{Messages: []wire.Message{{
				SeqNumber: 71, LockToken: "lock-71",
				LockedUntilMs: serverNow.Add(30*time.Second).UnixNano() / int64(time.Millisecond),
			}}})
		case wire.PathRenewBatch:
			var request wire.RenewBatchRequest
			if err := json.NewDecoder(req.Body).Decode(&request); err != nil || len(request.Messages) != 1 {
				t.Errorf("RenewBatch request = %+v, err %v", request, err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			time.Sleep(responseDelay)
			call := atomic.AddInt32(&renewCalls, 1)
			if call == 2 {
				close(secondRenew)
			}
			_ = json.NewEncoder(w).Encode(wire.RenewBatchResponse{Results: []wire.SettleItemResult{{
				SeqNumber: request.Messages[0].SeqNumber, Ok: true,
				LockedUntilMs: serverNow.Add(30*time.Second).UnixNano() / int64(time.Millisecond),
			}}})
		case wire.PathComplete:
			atomic.AddInt32(&completeCalls, 1)
			_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client, err := Open(context.Background(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	messages, err := client.Receive(context.Background(), "jobs")
	if err != nil || len(messages) != 1 {
		t.Fatalf("Receive messages = %d, err %v", len(messages), err)
	}
	message := messages[0]
	if !message.leaseClockUnavailable || !message.localLeaseDeadline.IsZero() {
		t.Fatalf("missing-header lease state = unavailable %v, local deadline %v", message.leaseClockUnavailable, message.localLeaseDeadline)
	}
	if message.leaseResponseRTT < responseDelay {
		t.Fatalf("missing-header response RTT = %s, want at least %s", message.leaseResponseRTT, responseDelay)
	}

	var warnings int32
	receiver := newReceiver(client, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) {
			if err.Error() != "mqlite: broker time headers unavailable; lease scheduling is using degraded clock mode" {
				t.Errorf("receiver diagnostic = %v", err)
				return
			}
			atomic.AddInt32(&warnings, 1)
		}),
	})
	receiver.process(context.Background(), message, func(context.Context, *Message) error {
		if got := atomic.LoadInt32(&renewCalls); got != 1 {
			t.Fatalf("renew calls before handler = %d, want one synchronous confirmation", got)
		}
		select {
		case <-secondRenew:
			return nil
		case <-time.After(2 * time.Second):
			t.Error("untrusted renewal cadence did not run")
			return nil
		}
	}, func(err error) { t.Errorf("fatal receiver error = %v", err) })
	if got := atomic.LoadInt32(&renewCalls); got < 2 {
		t.Fatalf("RenewBatch calls = %d, want synchronous confirmation plus bounded background renewal", got)
	}
	if got := atomic.LoadInt32(&completeCalls); got != 1 {
		t.Fatalf("Complete calls = %d, want one", got)
	}
	if got := atomic.LoadInt32(&warnings); got != 1 {
		t.Fatalf("degraded-clock diagnostics = %d, want one", got)
	}
}

func TestReceiverDoesNotMutateMessageDuringBackgroundRenewal(t *testing.T) {
	var renewCalls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		serverNow := time.Now()
		w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(serverNow.UnixNano()/int64(time.Millisecond), 10))
		switch req.URL.Path {
		case wire.PathReceive:
			_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{Messages: []wire.Message{{
				SeqNumber: 61, LockToken: "lock-61",
				LockedUntilMs: serverNow.Add(300*time.Millisecond).UnixNano() / int64(time.Millisecond),
			}}})
		case wire.PathRenewBatch:
			var request wire.RenewBatchRequest
			if err := json.NewDecoder(req.Body).Decode(&request); err != nil || len(request.Messages) != 1 {
				t.Errorf("RenewBatch request = %+v, err %v", request, err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			atomic.AddInt32(&renewCalls, 1)
			_ = json.NewEncoder(w).Encode(wire.RenewBatchResponse{Results: []wire.SettleItemResult{{
				SeqNumber: request.Messages[0].SeqNumber, Ok: true,
				LockedUntilMs: serverNow.Add(300*time.Millisecond).UnixNano() / int64(time.Millisecond),
			}}})
		case wire.PathComplete:
			_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client, err := Open(context.Background(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	messages, err := client.Receive(context.Background(), "jobs")
	if err != nil || len(messages) != 1 {
		t.Fatalf("Receive messages = %d, err %v", len(messages), err)
	}
	receiver := newReceiver(client, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) { t.Errorf("renewal diagnostic = %v", err) }),
	})
	receiver.process(context.Background(), messages[0], func(context.Context, *Message) error {
		until := time.Now().Add(350 * time.Millisecond)
		for time.Now().Before(until) {
			// Copying and formatting the public value is legal application code. All
			// renewal metadata must therefore remain goroutine-local after dispatch.
			_ = fmt.Sprintf("%v", *messages[0])
			runtime.Gosched()
		}
		return nil
	}, func(error) { t.Error("renewal failure must remain message-scoped") })
	if got := atomic.LoadInt32(&renewCalls); got < 2 {
		t.Fatalf("RenewBatch calls = %d, want concurrent background renewals", got)
	}
}

func TestReceiverReportsMissingBrokerTimeHeadersOnce(t *testing.T) {
	t.Run("one diagnostic for receiver lifetime", func(t *testing.T) {
		source := &fakeReceiveSource{}
		var warnings int32
		var handlers int32
		receiver := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(err error) {
			if err.Error() != "mqlite: broker time headers unavailable; lease scheduling is using degraded clock mode" {
				t.Errorf("diagnostic = %v", err)
			}
			atomic.AddInt32(&warnings, 1)
		})})
		for seq := int64(1); seq <= 2; seq++ {
			message := source.message(seq)
			message.leaseClockUnavailable = true
			receiver.process(context.Background(), message, func(context.Context, *Message) error {
				atomic.AddInt32(&handlers, 1)
				return nil
			}, func(error) { t.Error("diagnostic must not stop the receiver") })
		}
		if got := atomic.LoadInt32(&warnings); got != 1 {
			t.Fatalf("diagnostics = %d, want one", got)
		}
		if got := atomic.LoadInt32(&handlers); got != 2 {
			t.Fatalf("handler calls = %d, want two", got)
		}
	})

	t.Run("callback cancellation prevents dispatch", func(t *testing.T) {
		source := &fakeReceiveSource{}
		ctx, cancel := context.WithCancel(context.Background())
		var handlers int32
		receiver := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(error) { cancel() })})
		message := source.message(3)
		message.leaseClockUnavailable = true
		receiver.process(ctx, message, func(context.Context, *Message) error {
			atomic.AddInt32(&handlers, 1)
			return nil
		}, func(error) { t.Error("diagnostic must not stop the receiver") })
		if got := atomic.LoadInt32(&handlers); got != 0 {
			t.Fatalf("handler calls = %d, want none after callback cancellation", got)
		}
		if settles := source.settleSnapshot(); len(settles) != 0 {
			t.Fatalf("settlements = %+v, want none after callback cancellation", settles)
		}
	})

	t.Run("first missing renewal header is reported", func(t *testing.T) {
		base := &fakeReceiveSource{}
		message := base.message(4)
		message.localLeaseDeadline = time.Now().Add(120 * time.Millisecond)
		message.leaseClockResolution = time.Millisecond
		warning := make(chan struct{})
		var warningOnce sync.Once
		source := &deadlineLeaseSource{fakeReceiveSource: base}
		source.renewalLeaseFn = func(context.Context, *Message) (renewalLease, error) {
			return renewalLease{deadline: time.Now().Add(time.Second), clockUnavailable: true}, nil
		}
		receiver := newReceiver(source, "jobs", []ReceiverOption{
			WithAutoRenew(),
			WithErrorHandler(func(err error) {
				if err.Error() != "mqlite: broker time headers unavailable; lease scheduling is using degraded clock mode" {
					t.Errorf("diagnostic = %v", err)
				}
				warningOnce.Do(func() { close(warning) })
			}),
		})
		receiver.process(context.Background(), message, func(context.Context, *Message) error {
			select {
			case <-warning:
				return nil
			case <-time.After(time.Second):
				t.Error("missing renewal headers were not reported")
				return nil
			}
		}, func(error) { t.Error("degraded clock diagnostic must not stop the receiver") })
		if settles := base.settleSnapshot(); len(settles) != 1 || settles[0].op != "complete" {
			t.Fatalf("settlements = %+v, want completion after diagnostic", settles)
		}
	})
}

func TestReceiverAutoRenewFencesEveryAttemptReplay(t *testing.T) {
	tests := []struct {
		name        string
		renewErr    error
		wantHandler int32
		wantErrors  int32
	}{
		{name: "renew success", wantHandler: 1},
		{name: "lock lost", renewErr: ErrLockLost, wantErrors: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			base := &fakeReceiveSource{}
			base.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
				switch call {
				case 1:
					return nil, errors.New("lost receive response")
				case 2:
					message := base.message(48)
					// A slow client clock can make a lease that is stale at the
					// broker still appear comfortably usable locally.
					message.LockedUntil = time.Now().Add(time.Hour)
					return []*Message{message}, nil
				default:
					<-ctx.Done()
					return nil, ctx.Err()
				}
			}
			var renewCalls int32
			source := &deadlineLeaseSource{fakeReceiveSource: base}
			source.renewLeaseFn = func(context.Context, *Message) (time.Time, error) {
				atomic.AddInt32(&renewCalls, 1)
				if test.renewErr != nil {
					return time.Time{}, test.renewErr
				}
				return time.Now().Add(time.Minute), nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			var handlerCalls int32
			var observed int32
			receiver := newReceiver(source, "jobs", []ReceiverOption{
				WithAutoRenew(),
				WithErrorHandler(func(err error) {
					if !errors.Is(err, ErrLockLost) {
						t.Errorf("error notification = %v, want ErrLockLost", err)
					}
					atomic.AddInt32(&observed, 1)
					cancel()
				}),
			})
			err := receiver.Run(ctx, func(context.Context, *Message) error {
				atomic.AddInt32(&handlerCalls, 1)
				cancel()
				return nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error = %v, want context.Canceled", err)
			}
			if got := atomic.LoadInt32(&renewCalls); got != 1 {
				t.Fatalf("renew calls = %d, want one replay fence", got)
			}
			if got := atomic.LoadInt32(&handlerCalls); got != test.wantHandler {
				t.Fatalf("handler calls = %d, want %d", got, test.wantHandler)
			}
			if got := atomic.LoadInt32(&observed); got != test.wantErrors {
				t.Fatalf("error notifications = %d, want %d", got, test.wantErrors)
			}
			receives := base.receiveSnapshot()
			if len(receives) != 2 || receives[0].attemptID == "" || receives[0].attemptID != receives[1].attemptID {
				t.Fatalf("receive attempts = %+v, want one exact replay", receives)
			}
			settles := base.settleSnapshot()
			if test.wantHandler == 1 {
				if len(settles) != 1 || settles[0].op != "complete" || settles[0].seq != 48 {
					t.Fatalf("settlements = %+v, want replayed message completed", settles)
				}
			} else if len(settles) != 0 {
				t.Fatalf("settlements = %+v, want none after replay fence failed", settles)
			}
		})
	}
}

func TestReceiverAutoRenewReplayKeepsLegacyDeadlineUntrusted(t *testing.T) {
	base := &fakeReceiveSource{}
	base.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
		switch call {
		case 1:
			return nil, errors.New("lost receive response")
		case 2:
			message := base.message(51)
			// A slow client clock makes the replayed broker deadline look far
			// enough away that it must not become a legacy lease estimate.
			message.LockedUntil = time.Now().Add(time.Hour)
			return []*Message{message}, nil
		default:
			<-ctx.Done()
			return nil, ctx.Err()
		}
	}
	thirdRenew := make(chan struct{})
	base.renewFn = func(call int) error {
		if call == 3 {
			close(thirdRenew)
		}
		return nil
	}
	var deadlineRenewCalls int32
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewLeaseFn = func(context.Context, *Message) (time.Time, error) {
		atomic.AddInt32(&deadlineRenewCalls, 1)
		return time.Time{}, ErrUnsupported
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var handlerCalls int32
	var observed int32
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(error) {
			atomic.AddInt32(&observed, 1)
			cancel()
		}),
	})
	err := receiver.Run(ctx, func(context.Context, *Message) error {
		atomic.AddInt32(&handlerCalls, 1)
		select {
		case <-thirdRenew:
		case <-time.After(time.Second):
			t.Error("legacy replay inherited the untrusted future deadline")
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if got := atomic.LoadInt32(&deadlineRenewCalls); got != 1 {
		t.Fatalf("deadline-bearing renew calls = %d, want one capability probe", got)
	}
	if got := atomic.LoadInt32(&handlerCalls); got != 1 {
		t.Fatalf("handler calls = %d, want 1", got)
	}
	if got := atomic.LoadInt32(&observed); got != 0 {
		t.Fatalf("error notifications = %d, want 0", got)
	}
	settles := base.settleSnapshot()
	var renews, completes int
	for _, record := range settles {
		switch record.op {
		case "renew":
			renews++
		case "complete":
			completes++
		}
	}
	if renews != 3 || completes != 1 {
		t.Fatalf("settlements = %+v, want three legacy Renews then Complete", settles)
	}
}

func TestReceiverFailsClosedWhenSkewedLeaseRenewalFails(t *testing.T) {
	base := &fakeReceiveSource{}
	message := base.message(47)
	message.LockedUntil = time.Now().Add(-time.Second)
	var renewCalls int32
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewalLeaseFn = func(context.Context, *Message) (renewalLease, error) {
		if atomic.AddInt32(&renewCalls, 1) == 1 {
			// Initial confirmation commits, but the fast client clock cannot use
			// the broker's absolute deadline as local retry headroom.
			return renewalLease{deadline: time.Now().Add(-time.Second), clockResolution: time.Second}, nil
		}
		return renewalLease{}, errors.New("temporary renewal failure")
	}
	var handlerCalls int32
	var observed []error
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) { observed = append(observed, err) }),
	})
	receiver.process(context.Background(), message, func(ctx context.Context, _ *Message) error {
		atomic.AddInt32(&handlerCalls, 1)
		<-ctx.Done()
		return ctx.Err()
	}, func(error) { t.Error("transient skew renewal failure must not stop the receiver") })

	if got := atomic.LoadInt32(&handlerCalls); got != 1 {
		t.Fatalf("handler calls = %d, want 1", got)
	}
	if got := atomic.LoadInt32(&renewCalls); got != 2 {
		t.Fatalf("renew calls = %d, want confirmation then one failed renewal", got)
	}
	if len(observed) != 1 || !errors.Is(observed[0], ErrLockLost) {
		t.Fatalf("error notifications = %v, want one ErrLockLost", observed)
	}
	if settles := base.settleSnapshot(); len(settles) != 0 {
		t.Fatalf("settlements = %+v, want none after untrusted lease renewal failed", settles)
	}
}

func TestReceiverCancelsHangingRenewAtTrustedLeaseDeadline(t *testing.T) {
	base := &fakeReceiveSource{}
	message := base.message(49)
	message.LockedUntil = time.Now().Add(250 * time.Millisecond)
	renewStarted := make(chan struct{})
	renewCanceled := make(chan struct{})
	var renewCalls int32
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewLeaseFn = func(ctx context.Context, _ *Message) (time.Time, error) {
		atomic.AddInt32(&renewCalls, 1)
		close(renewStarted)
		<-ctx.Done()
		close(renewCanceled)
		return time.Time{}, ctx.Err()
	}
	observed := make(chan error, 1)
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) { observed <- err }),
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handlerCanceled := make(chan struct{})
	processDone := make(chan struct{})
	go func() {
		receiver.process(ctx, message, func(handlerCtx context.Context, _ *Message) error {
			<-handlerCtx.Done()
			close(handlerCanceled)
			return handlerCtx.Err()
		}, func(error) { t.Error("hanging renewal must not stop the receiver") })
		close(processDone)
	}()

	select {
	case <-renewStarted:
	case <-time.After(time.Second):
		cancel()
		<-processDone
		t.Fatal("trusted renewal did not start")
	}
	select {
	case <-processDone:
	case <-time.After(time.Second):
		cancel()
		<-processDone
		t.Fatal("trusted hanging renewal outlived its lease deadline")
	}
	select {
	case <-renewCanceled:
	default:
		t.Fatal("trusted hanging renewal context was not canceled")
	}
	select {
	case <-handlerCanceled:
	default:
		t.Fatal("trusted hanging renewal did not cancel the handler")
	}
	if got := atomic.LoadInt32(&renewCalls); got != 1 {
		t.Fatalf("renew calls = %d, want 1", got)
	}
	select {
	case err := <-observed:
		if !errors.Is(err, ErrLockLost) {
			t.Fatalf("error notification = %v, want ErrLockLost", err)
		}
	default:
		t.Fatal("trusted hanging renewal did not report lock loss")
	}
	if settles := base.settleSnapshot(); len(settles) != 0 {
		t.Fatalf("settlements = %+v, want none after hanging renewal", settles)
	}
}

func TestReceiverCancelsHangingRenewAtUntrustedProbeTimeout(t *testing.T) {
	base := &fakeReceiveSource{}
	message := base.message(50)
	message.LockedUntil = time.Now().Add(-time.Second)
	renewStarted := make(chan struct{})
	renewCanceled := make(chan struct{})
	var renewCalls int32
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	source.renewalLeaseFn = func(ctx context.Context, _ *Message) (renewalLease, error) {
		if atomic.AddInt32(&renewCalls, 1) == 1 {
			// The synchronous dispatch gate succeeds but cannot provide a locally
			// trustworthy deadline under persistent clock skew.
			return renewalLease{deadline: time.Now().Add(-time.Second), clockResolution: time.Second}, nil
		}
		close(renewStarted)
		<-ctx.Done()
		close(renewCanceled)
		return renewalLease{}, ctx.Err()
	}
	observed := make(chan error, 1)
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) { observed <- err }),
	})
	receiver.renewAttemptTimeout = 50 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handlerCanceled := make(chan struct{})
	processDone := make(chan struct{})
	go func() {
		receiver.process(ctx, message, func(handlerCtx context.Context, _ *Message) error {
			<-handlerCtx.Done()
			close(handlerCanceled)
			return handlerCtx.Err()
		}, func(error) { t.Error("hanging renewal must not stop the receiver") })
		close(processDone)
	}()

	select {
	case <-renewStarted:
	case <-time.After(time.Second):
		cancel()
		<-processDone
		t.Fatal("untrusted renewal probe did not start")
	}
	select {
	case <-processDone:
	case <-time.After(time.Second):
		cancel()
		<-processDone
		t.Fatal("untrusted hanging renewal outlived its probe timeout")
	}
	select {
	case <-renewCanceled:
	default:
		t.Fatal("untrusted hanging renewal context was not canceled")
	}
	select {
	case <-handlerCanceled:
	default:
		t.Fatal("untrusted hanging renewal did not cancel the handler")
	}
	if got := atomic.LoadInt32(&renewCalls); got != 2 {
		t.Fatalf("renew calls = %d, want dispatch confirmation then one probe", got)
	}
	select {
	case err := <-observed:
		if !errors.Is(err, ErrLockLost) {
			t.Fatalf("error notification = %v, want ErrLockLost", err)
		}
	default:
		t.Fatal("untrusted hanging renewal did not report lock loss")
	}
	if settles := base.settleSnapshot(); len(settles) != 0 {
		t.Fatalf("settlements = %+v, want none after hanging renewal", settles)
	}
}

func TestAutoRenewIntervalStaysInsideShortLease(t *testing.T) {
	tests := []struct {
		name        string
		remaining   time.Duration
		responseRTT time.Duration
		want        time.Duration
	}{
		{name: "one second", remaining: time.Second, want: (time.Second - leaseDeadlineSafety) / 3},
		{name: "spin guard", remaining: 120 * time.Millisecond, want: 50 * time.Millisecond},
		{name: "twenty milliseconds", remaining: 20 * time.Millisecond, want: 0},
		{name: "measured RTT starts immediately", remaining: 600 * time.Millisecond, responseRTT: 400 * time.Millisecond, want: 0},
		{name: "measured RTT caps ordinary cadence", remaining: time.Second, responseRTT: 400 * time.Millisecond, want: 180 * time.Millisecond},
		{name: "long lease", remaining: time.Minute, want: (time.Minute - leaseDeadlineSafety) / 3},
		{name: "smallest positive", remaining: time.Nanosecond, want: 0},
		{name: "expired", remaining: 0, want: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := autoRenewInterval(test.remaining, test.responseRTT); got != test.want {
				t.Fatalf("autoRenewInterval(%s, %s) = %s, want %s", test.remaining, test.responseRTT, got, test.want)
			}
		})
	}
}

func TestInitialLeaseConfirmationAccountsForClockPrecisionAndRTT(t *testing.T) {
	tests := []struct {
		name      string
		lease     renewalLease
		remaining time.Duration
		want      bool
	}{
		{name: "ordinary exact lease", lease: renewalLease{clockResolution: time.Millisecond}, remaining: time.Second},
		{name: "exact lease near measured RTT", lease: renewalLease{clockResolution: time.Millisecond, responseRTT: 400 * time.Millisecond}, remaining: 600 * time.Millisecond, want: true},
		{name: "coarse Date lower bound", lease: renewalLease{clockResolution: time.Second}, remaining: 800 * time.Millisecond, want: true},
		{name: "pathological exact lease", lease: renewalLease{clockResolution: time.Millisecond}, remaining: 45 * time.Millisecond, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := needsInitialLeaseConfirmation(test.lease, test.remaining); got != test.want {
				t.Fatalf("needsInitialLeaseConfirmation = %v, want %v", got, test.want)
			}
		})
	}
}

func TestRenewRetryClassification(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "transport", err: errors.New("connection reset"), want: true},
		{name: "ambiguous outcome", err: ErrOutcomeUnknown, want: true},
		{
			name: "invalid renewal acknowledgement wrapped as ambiguous",
			err: &ambiguousOutcomeError{
				operation: "Renew",
				cause:     &invalidSuccessResponseError{cause: errors.New("missing ok")},
			},
			want: true,
		},
		{name: "HTTP 503", err: &HTTPError{StatusCode: 503, cause: errors.New("unavailable")}, want: true},
		{name: "HTTP 503 overrides permission code", err: &HTTPError{StatusCode: 503, cause: ErrPermissionDenied}, want: true},
		{name: "HTTP 429", err: &HTTPError{StatusCode: 429, cause: errors.New("throttled")}, want: true},
		{name: "broker HTTP 499 wraps cancellation", err: &HTTPError{StatusCode: 499, cause: context.Canceled}, want: true},
		{name: "HTTP 400 overrides internal code", err: &HTTPError{StatusCode: 400, cause: errors.New("internal")}},
		{name: "caller cancellation", err: context.Canceled},
		{name: "lock lost", err: ErrLockLost},
		{name: "invalid argument", err: ErrInvalidArgument},
		{name: "permission denied", err: ErrPermissionDenied},
		{name: "unsupported", err: ErrUnsupported},
		{name: "request deadline", err: context.DeadlineExceeded, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := retryableRenewError(test.err); got != test.want {
				t.Fatalf("retryableRenewError(%v) = %v, want %v", test.err, got, test.want)
			}
		})
	}
}

func TestSettlementExhaustionPreservesHTTPStatusClassification(t *testing.T) {
	receiver := newReceiver(nil, "jobs", nil)
	tests := []struct {
		name      string
		err       error
		wantFatal bool
	}{
		{name: "503 overrides permission body", err: &HTTPError{StatusCode: 503, cause: ErrPermissionDenied}},
		{name: "403 permission is fatal", err: &HTTPError{StatusCode: 403, cause: ErrPermissionDenied}, wantFatal: true},
		{name: "local permission is fatal", err: ErrPermissionDenied, wantFatal: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fatal := false
			receiver.settleError(test.err, func(error) { fatal = true })
			if fatal != test.wantFatal {
				t.Fatalf("fatal = %v, want %v for %v", fatal, test.wantFatal, test.err)
			}
		})
	}
}

func TestRetryBackoffIsExponentialBoundedAndJittered(t *testing.T) {
	wants := []time.Duration{
		500 * time.Millisecond,
		time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		10 * time.Second,
		10 * time.Second,
	}
	for failures, want := range wants {
		if got := exponentialBackoff(500*time.Millisecond, 10*time.Second, failures); got != want {
			t.Fatalf("backoff after %d failures = %s, want %s", failures, got, want)
		}
	}
	for i := 0; i < 100; i++ {
		got := jitterBackoff(time.Second)
		if got < 500*time.Millisecond || got > time.Second {
			t.Fatalf("jittered backoff = %s, want [500ms, 1s]", got)
		}
	}
}

func TestReceiverRetriesOneRequestDeadlineRenewFailure(t *testing.T) {
	secondRenew := make(chan struct{})
	source := &fakeReceiveSource{}
	source.renewFn = func(call int) error {
		if call == 1 {
			return context.DeadlineExceeded
		}
		if call == 2 {
			close(secondRenew)
		}
		return nil
	}
	var returned int32
	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		if atomic.CompareAndSwapInt32(&returned, 0, 1) {
			message := source.message(10)
			message.LockedUntil = time.Now().Add(200 * time.Millisecond)
			return []*Message{message}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	var observed int32
	ctx, cancel := context.WithCancel(context.Background())
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(error) { atomic.AddInt32(&observed, 1) }),
	})
	receiver.renewRetryBackoff = 20 * time.Millisecond
	receiver.maxRenewBackoff = 40 * time.Millisecond
	receiver.jitter = func(delay time.Duration) time.Duration { return delay }
	err := receiver.Run(ctx, func(context.Context, *Message) error {
		select {
		case <-secondRenew:
		case <-time.After(time.Second):
			t.Error("transient renewal was not retried")
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
	settles := source.settleSnapshot()
	var renews, completes int
	for _, record := range settles {
		switch record.op {
		case "renew":
			renews++
		case "complete":
			completes++
		}
	}
	if renews < 2 || completes != 1 {
		t.Fatalf("settlements = %+v", settles)
	}
	if settles[len(settles)-1].op != "complete" {
		t.Fatalf("renewal overlapped terminal settlement: %+v", settles)
	}
	if got := atomic.LoadInt32(&observed); got != 0 {
		t.Fatalf("error notifications = %d, want 0 after recovered renewal", got)
	}
}

func TestReceiverRetriesHTTP503RenewalDespitePermissionBody(t *testing.T) {
	secondRenew := make(chan struct{})
	source := &fakeReceiveSource{}
	source.renewFn = func(call int) error {
		if call == 1 {
			return &HTTPError{StatusCode: http.StatusServiceUnavailable, cause: ErrPermissionDenied}
		}
		if call == 2 {
			close(secondRenew)
		}
		return nil
	}
	var returned int32
	source.receiveFn = func(ctx context.Context, _ int, _ receiveRecord) ([]*Message, error) {
		if atomic.CompareAndSwapInt32(&returned, 0, 1) {
			message := source.message(11)
			message.LockedUntil = time.Now().Add(200 * time.Millisecond)
			return []*Message{message}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	var observed int32
	ctx, cancel := context.WithCancel(context.Background())
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(error) { atomic.AddInt32(&observed, 1) }),
	})
	receiver.renewRetryBackoff = 20 * time.Millisecond
	receiver.maxRenewBackoff = 40 * time.Millisecond
	receiver.jitter = func(delay time.Duration) time.Duration { return delay }
	err := receiver.Run(ctx, func(context.Context, *Message) error {
		select {
		case <-secondRenew:
		case <-time.After(time.Second):
			t.Error("HTTP 503 renewal was not retried")
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if got := atomic.LoadInt32(&observed); got != 0 {
		t.Fatalf("error notifications = %d, want none after recovered renewal", got)
	}
	settles := source.settleSnapshot()
	var renews, completes int
	for _, record := range settles {
		switch record.op {
		case "renew":
			renews++
		case "complete":
			completes++
		}
	}
	if renews < 2 || completes != 1 {
		t.Fatalf("settlements = %+v, want recovered renewal followed by Complete", settles)
	}
}

func TestReceiverRetriesRenewalThroughTransientWindow(t *testing.T) {
	renewed := make(chan struct{})
	source := &fakeReceiveSource{}
	source.renewFn = func(call int) error {
		if call <= 2 {
			return errors.New("temporary renew failure")
		}
		if call == 3 {
			close(renewed)
		}
		return nil
	}
	var returned int32
	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		if atomic.CompareAndSwapInt32(&returned, 0, 1) {
			message := source.message(20)
			message.LockedUntil = time.Now().Add(500 * time.Millisecond)
			return []*Message{message}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	var observed int32
	ctx, cancel := context.WithCancel(context.Background())
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(error) { atomic.AddInt32(&observed, 1) }),
	})
	receiver.renewRetryBackoff = 20 * time.Millisecond
	receiver.maxRenewBackoff = 40 * time.Millisecond
	receiver.jitter = func(delay time.Duration) time.Duration { return delay }
	err := receiver.Run(ctx, func(context.Context, *Message) error {
		select {
		case <-renewed:
		case <-time.After(800 * time.Millisecond):
			t.Error("renewal did not recover after the transient window")
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
	settles := source.settleSnapshot()
	var renews, completes int
	for _, record := range settles {
		switch record.op {
		case "renew":
			renews++
		case "complete":
			completes++
		}
	}
	if renews != 3 || completes != 1 {
		t.Fatalf("settlements = %+v, want three renewals then one completion", settles)
	}
	if got := atomic.LoadInt32(&observed); got != 0 {
		t.Fatalf("error notifications = %d, want 0 after recovered renewal", got)
	}
}

func TestReceiverRequiresContinuedConfirmationForUnusableRenewDeadline(t *testing.T) {
	tests := []struct {
		name       string
		deadline   func() time.Time
		renewCalls int32
	}{
		{name: "zero", deadline: func() time.Time { return time.Time{} }, renewCalls: 2},
		{name: "expired", deadline: func() time.Time { return time.Now().Add(-time.Second) }, renewCalls: 2},
		{name: "inside safety window", deadline: func() time.Time { return time.Now().Add(5 * time.Millisecond) }, renewCalls: 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			base := &fakeReceiveSource{}
			var delivered int32
			base.receiveFn = func(ctx context.Context, _ int, _ receiveRecord) ([]*Message, error) {
				if atomic.CompareAndSwapInt32(&delivered, 0, 1) {
					message := base.message(30)
					message.LockedUntil = time.Now().Add(300 * time.Millisecond)
					return []*Message{message}, nil
				}
				<-ctx.Done()
				return nil, ctx.Err()
			}
			var renewCalls int32
			source := &deadlineLeaseSource{fakeReceiveSource: base}
			source.renewalLeaseFn = func(context.Context, *Message) (renewalLease, error) {
				if atomic.AddInt32(&renewCalls, 1) == 1 {
					return renewalLease{deadline: test.deadline(), deadlineUntrusted: true}, nil
				}
				return renewalLease{}, ErrLockLost
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			var observed int32
			handlerCanceled := make(chan struct{})
			receiver := newReceiver(source, "jobs", []ReceiverOption{
				WithAutoRenew(),
				WithErrorHandler(func(err error) {
					if !errors.Is(err, ErrLockLost) {
						t.Errorf("error notification = %v, want ErrLockLost", err)
					}
					atomic.AddInt32(&observed, 1)
					cancel()
				}),
			})
			err := receiver.Run(ctx, func(handlerCtx context.Context, _ *Message) error {
				<-handlerCtx.Done()
				close(handlerCanceled)
				return handlerCtx.Err()
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error = %v, want context canceled", err)
			}
			select {
			case <-handlerCanceled:
			default:
				t.Fatal("unusable committed deadline did not cancel handler")
			}
			if got := atomic.LoadInt32(&renewCalls); got != test.renewCalls {
				t.Fatalf("deadline renewal calls = %d, want %d", got, test.renewCalls)
			}
			if got := atomic.LoadInt32(&observed); got != 1 {
				t.Fatalf("error notifications = %d, want one ErrLockLost", got)
			}
			if settles := base.settleSnapshot(); len(settles) != 0 {
				t.Fatalf("settlements after unusable committed deadline = %+v, want none", settles)
			}
		})
	}
}

func TestReceiverCancelsHandlerOnceLeaseIsLost(t *testing.T) {
	source := &fakeReceiveSource{}
	source.renewFn = func(int) error { return errors.New("broker unavailable") }
	var returned int32
	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		if atomic.CompareAndSwapInt32(&returned, 0, 1) {
			message := source.message(21)
			message.LockedUntil = time.Now().Add(120 * time.Millisecond)
			return []*Message{message}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var handlerCanceled int32
	var observedMu sync.Mutex
	var observed []error
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(err error) {
			observedMu.Lock()
			observed = append(observed, err)
			observedMu.Unlock()
		}),
	})
	receiver.renewRetryBackoff = 20 * time.Millisecond
	receiver.maxRenewBackoff = 40 * time.Millisecond
	receiver.jitter = func(delay time.Duration) time.Duration { return delay }
	err := receiver.Run(ctx, func(handlerCtx context.Context, _ *Message) error {
		select {
		case <-handlerCtx.Done():
			atomic.StoreInt32(&handlerCanceled, 1)
			cancel()
			return handlerCtx.Err()
		case <-time.After(500 * time.Millisecond):
			cancel()
			return nil
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
	if atomic.LoadInt32(&handlerCanceled) != 1 {
		t.Fatalf("handler was not canceled promptly when its lease expired")
	}
	settles := source.settleSnapshot()
	if len(settles) == 0 {
		t.Fatalf("settlements = %+v, want renewal attempts", settles)
	}
	// Renewal attempts are expected, but a known-lost token must never receive
	// terminal settlement from the managed receiver.
	for _, record := range settles {
		if record.op == "complete" || record.op == "abandon" {
			t.Fatalf("known-lost token received terminal settlement: %+v", settles)
		}
	}
	if len(settles) > 5 {
		t.Fatalf("renewal retries spun near the lease deadline: %+v", settles)
	}
	observedMu.Lock()
	defer observedMu.Unlock()
	if len(observed) != 1 || !errors.Is(observed[0], ErrLockLost) {
		t.Fatalf("error notifications = %v, want one ErrLockLost", observed)
	}
}

func TestReceiverUsesRenewBatchDeadline(t *testing.T) {
	var renewBatchCalls int32
	var renewCalls int32
	renewed := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(time.Now().UnixNano()/int64(time.Millisecond), 10))
		switch req.URL.Path {
		case wire.PathReceive:
			_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{Messages: []wire.Message{{
				SeqNumber: 1, LockToken: "lock-1",
				LockedUntilMs: time.Now().Add(90*time.Millisecond).UnixNano() / int64(time.Millisecond),
			}}})
		case wire.PathRenewBatch:
			atomic.AddInt32(&renewBatchCalls, 1)
			select {
			case renewed <- struct{}{}:
			default:
			}
			_ = json.NewEncoder(w).Encode(wire.RenewBatchResponse{Results: []wire.SettleItemResult{{
				SeqNumber: 1, Ok: true,
				LockedUntilMs: time.Now().Add(600*time.Millisecond).UnixNano() / int64(time.Millisecond),
			}}})
		case wire.PathRenew:
			atomic.AddInt32(&renewCalls, 1)
			_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
		case wire.PathComplete:
			_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client, err := Open(context.Background(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	receiver := client.Receiver("jobs", WithAutoRenew())
	err = receiver.Run(ctx, func(context.Context, *Message) error {
		select {
		case <-renewed:
		case <-time.After(400 * time.Millisecond):
			t.Error("managed receiver did not call RenewBatch")
		}
		time.Sleep(100 * time.Millisecond)
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
	if got := atomic.LoadInt32(&renewBatchCalls); got != 1 {
		t.Fatalf("RenewBatch calls = %d, want 1 after deadline reset", got)
	}
	if got := atomic.LoadInt32(&renewCalls); got != 0 {
		t.Fatalf("single Renew calls = %d, want 0", got)
	}
}

func TestReceiverRetriesInvalidRenewBatchAcknowledgement(t *testing.T) {
	var renewCalls int32
	renewed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(time.Now().UnixNano()/int64(time.Millisecond), 10))
		switch req.URL.Path {
		case wire.PathReceive:
			_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{Messages: []wire.Message{{
				SeqNumber: 1, LockToken: "lock-1",
				LockedUntilMs: time.Now().Add(150*time.Millisecond).UnixNano() / int64(time.Millisecond),
			}}})
		case wire.PathRenewBatch:
			call := atomic.AddInt32(&renewCalls, 1)
			if call == 1 {
				_, _ = io.WriteString(w, `{"results":[{"seq_number":1}]}`)
				return
			}
			_ = json.NewEncoder(w).Encode(wire.RenewBatchResponse{Results: []wire.SettleItemResult{{
				SeqNumber: 1, Ok: true,
				LockedUntilMs: time.Now().Add(time.Second).UnixNano() / int64(time.Millisecond),
			}}})
			if call == 2 {
				close(renewed)
			}
		case wire.PathComplete:
			_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client, err := Open(context.Background(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var notifications int32
	receiver := client.Receiver("jobs", WithAutoRenew(), WithErrorHandler(func(error) {
		atomic.AddInt32(&notifications, 1)
	}))
	receiver.renewRetryBackoff = time.Millisecond
	receiver.maxRenewBackoff = time.Millisecond
	receiver.jitter = func(delay time.Duration) time.Duration { return delay }
	err = receiver.Run(ctx, func(context.Context, *Message) error {
		select {
		case <-renewed:
		case <-time.After(500 * time.Millisecond):
			t.Error("invalid renewal acknowledgement was not retried")
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if got := atomic.LoadInt32(&renewCalls); got != 2 {
		t.Fatalf("RenewBatch calls = %d, want 2", got)
	}
	if got := atomic.LoadInt32(&notifications); got != 0 {
		t.Fatalf("error notifications = %d, want none after recovered retry", got)
	}
}

func TestRenewCapabilityProbeDoesNotSerializeMessages(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &concurrentLeaseSource{
		fakeReceiveSource: base,
		both:              make(chan struct{}),
		release:           make(chan struct{}),
	}
	receiver := newReceiver(source, "jobs", nil)
	done := make(chan error, 2)
	for seq := int64(1); seq <= 2; seq++ {
		message := base.message(seq)
		go func(m *Message) {
			_, err := receiver.renewMessage(context.Background(), m, time.Second, renewalLease{})
			done <- err
		}(message)
	}
	select {
	case <-source.both:
	case <-time.After(2 * time.Second):
		close(source.release)
		t.Fatal("one deadline-bearing renewal blocked another behind capability state")
	}
	close(source.release)
	for i := 0; i < 2; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func TestReceiverPermanentlyFallsBackWhenRenewBatchUnsupported(t *testing.T) {
	var renewBatchCalls int32
	var renewCalls int32
	twoSingles := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case wire.PathReceive:
			_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{Messages: []wire.Message{{
				SeqNumber: 1, LockToken: "lock-1",
				LockedUntilMs: time.Now().Add(300*time.Millisecond).UnixNano() / int64(time.Millisecond),
			}}})
		case wire.PathRenewBatch:
			atomic.AddInt32(&renewBatchCalls, 1)
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(wire.ErrorBody{Message: "no such path: " + wire.PathRenewBatch})
		case wire.PathRenew:
			if atomic.AddInt32(&renewCalls, 1) == 2 {
				close(twoSingles)
			}
			_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
		case wire.PathComplete:
			_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client, err := Open(context.Background(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	receiver := client.Receiver("jobs", WithAutoRenew())
	err = receiver.Run(ctx, func(context.Context, *Message) error {
		select {
		case <-twoSingles:
		case <-time.After(time.Second):
			t.Error("single-message fallback did not keep renewing")
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
	if got := atomic.LoadInt32(&renewBatchCalls); got != 1 {
		t.Fatalf("RenewBatch calls = %d, want one capability probe", got)
	}
	if got := atomic.LoadInt32(&renewCalls); got < 2 {
		t.Fatalf("single Renew calls = %d, want at least 2", got)
	}
}

func TestReceiverStopsRenewalBeforeSettlementAfterPermanentRenewError(t *testing.T) {
	source := &fakeReceiveSource{}
	source.renewFn = func(int) error { return ErrPermissionDenied }
	var returned int32
	secondReceive := make(chan struct{})
	source.receiveFn = func(ctx context.Context, call int, record receiveRecord) ([]*Message, error) {
		if atomic.CompareAndSwapInt32(&returned, 0, 1) {
			message := source.message(11)
			message.LockedUntil = time.Now().Add(120 * time.Millisecond)
			return []*Message{message}, nil
		}
		close(secondReceive)
		<-ctx.Done()
		return nil, ctx.Err()
	}

	errorEntered := make(chan struct{})
	releaseError := make(chan struct{})
	handlerCanceled := make(chan struct{})
	receiver := newReceiver(source, "jobs", []ReceiverOption{
		WithAutoRenew(),
		WithErrorHandler(func(error) {
			close(errorEntered)
			<-releaseError
		}),
	})
	done := make(chan error, 1)
	go func() {
		done <- receiver.Run(context.Background(), func(ctx context.Context, _ *Message) error {
			<-ctx.Done()
			close(handlerCanceled)
			return nil
		})
	}()
	select {
	case <-errorEntered:
	case <-time.After(time.Second):
		t.Fatal("permanent renewal error was not reported")
	}
	select {
	case <-handlerCanceled:
	case <-time.After(2 * time.Second):
		close(releaseError)
		t.Fatal("slow error handler delayed message handler cancellation")
	}
	select {
	case <-secondReceive:
		close(releaseError)
		<-done
		t.Fatal("receiver issued another claim while reporting permanent renewal failure")
	case <-time.After(100 * time.Millisecond):
	}
	close(releaseError)
	err := <-done
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("Run error = %v, want ErrPermissionDenied", err)
	}
	settles := source.settleSnapshot()
	if len(settles) != 1 || settles[0].op != "renew" {
		t.Fatalf("settlements = %+v", settles)
	}
	if receives := source.receiveSnapshot(); len(receives) != 1 {
		t.Fatalf("receive calls = %d, want one", len(receives))
	}
}

func TestPermanentRenewalStopsRunBeforeHandlerAndNotification(t *testing.T) {
	events := make([]string, 0, 3)
	receiver := newReceiver(nil, "jobs", []ReceiverOption{
		WithErrorHandler(func(error) { events = append(events, "notify") }),
	})
	receiver.stopPermanentRenewal(
		func() { events = append(events, "cancel-handler") },
		ErrPermissionDenied,
		func(error) { events = append(events, "fail-run") },
	)
	if got := fmt.Sprint(events); got != "[fail-run cancel-handler notify]" {
		t.Fatalf("permanent renewal order = %s, want receiver stop before handler cancellation and notification", got)
	}
}

func TestReceiverJoinsInFlightRenewBeforeComplete(t *testing.T) {
	settler := newBlockingRenewSettler()
	message := &Message{
		SequenceNumber: 12,
		LockedUntil:    time.Now().Add(120 * time.Millisecond),
		queue:          "jobs",
		lockToken:      "token-12",
		s:              settler,
	}
	receiver := newReceiver(nil, "jobs", []ReceiverOption{WithAutoRenew()})
	failures := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		receiver.process(context.Background(), message, func(context.Context, *Message) error {
			<-settler.renewStarted
			return nil
		}, func(err error) {
			failures <- err
		})
		close(done)
	}()

	select {
	case <-settler.renewStarted:
	case <-time.After(time.Second):
		close(settler.allowRenewReturn)
		t.Fatal("in-flight renewal did not start")
	}

	settledEarly := false
	select {
	case <-settler.completeCalled:
		settledEarly = true
	case <-settler.renewCanceled:
		t.Error("normal handoff canceled a healthy renewal")
	case <-time.After(20 * time.Millisecond):
	}
	close(settler.allowRenewReturn)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("process did not return after renewal stopped")
	}
	select {
	case err := <-failures:
		t.Fatalf("unexpected receiver failure: %v", err)
	default:
	}
	if settledEarly {
		t.Fatal("Complete ran while Renew was still in flight")
	}
	operations := settler.snapshot()
	if len(operations) != 2 || operations[0] != "renew returned" || operations[1] != "complete" {
		t.Fatalf("operations = %v", operations)
	}
}

func TestReceiverStopsIdleRenewLoopBeforeComplete(t *testing.T) {
	source := &fakeReceiveSource{}
	message := source.message(13)
	message.LockedUntil = time.Now().Add(time.Hour)
	receiver := newReceiver(source, "jobs", []ReceiverOption{WithAutoRenew()})
	failures := make(chan error, 1)
	receiver.process(context.Background(), message, func(context.Context, *Message) error {
		return nil
	}, func(err error) {
		failures <- err
	})

	select {
	case err := <-failures:
		t.Fatalf("unexpected receiver failure: %v", err)
	default:
	}
	settles := source.settleSnapshot()
	if len(settles) != 1 || settles[0].op != "complete" {
		t.Fatalf("settlements = %+v", settles)
	}
}

func TestReceiverRejectsOversizedReceiveBatch(t *testing.T) {
	source := &fakeReceiveSource{}
	source.receiveFn = func(context.Context, int, receiveRecord) ([]*Message, error) {
		return []*Message{source.message(1), source.message(2)}, nil
	}
	receiver := newReceiver(source, "jobs", nil)
	err := receiver.Run(context.Background(), func(context.Context, *Message) error { return nil })
	if err == nil || len(source.settleSnapshot()) != 0 {
		t.Fatalf("Run error = %v, settlements = %+v", err, source.settleSnapshot())
	}
}

type legacyRenewObservedTransport struct {
	next    http.RoundTripper
	observe func(*http.Request)
}

func (t legacyRenewObservedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.observe(req)
	return t.next.RoundTrip(req)
}

// Repeated successful legacy Renew replies carry no deadline. Their network
// latency must reduce this RPC's remaining window, not the next lease estimate.
func TestLegacyRenewRetainsLeaseEstimate(t *testing.T) {
	for _, tc := range []struct {
		name         string
		hangAt       int
		wantComplete bool
	}{
		{"repeated-success", 0, true},
		{"hung-renewal-still-obeys-watchdog", 3, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var claimed bool
			var lockedUntil time.Time
			var renews, batches, completes int
			var callbackErrors []error
			type observedDeadline struct {
				deadline, actualLease time.Time
				present               bool
			}
			var deadlines []observedDeadline
			settled := make(chan struct{}, 1)
			stopServer := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Mqlite-Server-Time-Ms", strconv.FormatInt(time.Now().UnixNano()/int64(time.Millisecond), 10))
				switch req.URL.Path {
				case "/mqlite.v1.QueueService/Receive":
					mu.Lock()
					if claimed {
						mu.Unlock()
						select {
						case <-req.Context().Done():
						case <-stopServer:
						}
						return
					}
					claimed = true
					// This delivery has already spent 100ms of its one-second lease.
					// Renew below always grants the full one-second duration.
					lockedUntil = time.Now().Add(900 * time.Millisecond)
					deadline := lockedUntil.UnixNano() / int64(time.Millisecond)
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(map[string]interface{}{"messages": []interface{}{map[string]interface{}{
						"seq_number": 1, "body": "eA==", "lock_token": "legacy-token", "locked_until_ms": deadline,
					}}})
				case "/mqlite.v1.QueueService/RenewBatch":
					mu.Lock()
					batches++
					mu.Unlock()
					w.WriteHeader(http.StatusNotFound)
					_, _ = fmt.Fprint(w, `{"message":"no such path: RenewBatch"}`)
				case "/mqlite.v1.QueueService/Renew":
					mu.Lock()
					renews++
					call := renews
					mu.Unlock()
					if call == tc.hangAt {
						select {
						case <-req.Context().Done():
						case <-stopServer:
						}
						return
					}
					mu.Lock()
					valid := time.Now().Before(lockedUntil)
					if valid {
						lockedUntil = time.Now().Add(time.Second)
					}
					mu.Unlock()
					if !valid {
						w.WriteHeader(http.StatusConflict)
						_, _ = fmt.Fprint(w, `{"code":"lock_lost"}`)
						return
					}
					// Delay the response after the broker has extended the lock, so
					// the watchdog must account for response-path network latency.
					select {
					case <-time.After(200 * time.Millisecond):
					case <-req.Context().Done():
						return
					}
					_, _ = fmt.Fprint(w, `{"ok":true}`)
				case "/mqlite.v1.QueueService/Complete":
					mu.Lock()
					valid := time.Now().Before(lockedUntil)
					if valid {
						completes++
					}
					mu.Unlock()
					if !valid {
						w.WriteHeader(http.StatusConflict)
						_, _ = fmt.Fprint(w, `{"code":"lock_lost"}`)
						return
					}
					_, _ = fmt.Fprint(w, `{"ok":true}`)
					settled <- struct{}{}
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			defer close(stopServer)
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			transport := http.DefaultTransport.(*http.Transport).Clone()
			defer transport.CloseIdleConnections()
			observed := legacyRenewObservedTransport{next: transport, observe: func(req *http.Request) {
				if req.URL.Path != "/mqlite.v1.QueueService/Renew" {
					return
				}
				deadline, present := req.Context().Deadline()
				mu.Lock()
				deadlines = append(deadlines, observedDeadline{deadline: deadline, actualLease: lockedUntil, present: present})
				mu.Unlock()
			}}
			client, err := Open(ctx, server.URL, WithHTTPClient(&http.Client{Transport: observed}))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			type handlerResult struct {
				completed bool
				remaining time.Duration
			}
			handlerExit := make(chan handlerResult, 1)
			runDone := make(chan error, 1)
			receiver := client.Receiver("jobs", WithAutoRenew(), WithErrorHandler(func(err error) {
				mu.Lock()
				callbackErrors = append(callbackErrors, err)
				mu.Unlock()
			}))
			go func() {
				runDone <- receiver.Run(ctx, func(handlerCtx context.Context, _ *Message) error {
					var result error
					completed := false
					select {
					case <-time.After(4 * time.Second):
						completed = true
					case <-handlerCtx.Done():
						result = handlerCtx.Err()
					}
					mu.Lock()
					remaining := time.Until(lockedUntil)
					mu.Unlock()
					handlerExit <- handlerResult{completed: completed, remaining: remaining}
					return result
				})
			}()
			var outcome handlerResult
			select {
			case outcome = <-handlerExit:
			case <-ctx.Done():
				t.Fatal("handler did not finish within the test budget")
			}
			if outcome.completed {
				select {
				case <-settled:
				case <-ctx.Done():
					t.Fatal("completed handler did not settle")
				}
			}
			callerErr := ctx.Err()
			cancel()
			if err := <-runDone; !errors.Is(err, context.Canceled) {
				t.Fatalf("Run returned %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			t.Logf("completed=%t remaining=%s renews=%d batch_probes=%d completes=%d callbacks=%v", outcome.completed, outcome.remaining, renews, batches, completes, callbackErrors)
			if batches != 1 || outcome.completed != tc.wantComplete {
				t.Fatalf("legacy renewal outcome: completed=%t want=%t; batch probes=%d", outcome.completed, tc.wantComplete, batches)
			}
			if tc.wantComplete && (completes != 1 || renews < 5 || len(callbackErrors) != 0) {
				t.Fatalf("successful renewals did not retain the lease: complete=%d renews=%d callbacks=%v", completes, renews, callbackErrors)
			}
			if tc.hangAt > 0 {
				if len(deadlines) < tc.hangAt {
					t.Fatalf("missing hung request deadline: %d", len(deadlines))
				}
				captured := deadlines[tc.hangAt-1]
				if !captured.present || captured.deadline.After(captured.actualLease) {
					t.Fatalf("hung request watchdog %s exceeds the last confirmed real lease %s", captured.deadline, captured.actualLease)
				}
			}
			if !tc.wantComplete && (completes != 0 || len(callbackErrors) != 1 || !errors.Is(callbackErrors[0], ErrLockLost) || callerErr != nil) {
				t.Fatalf("hung renewal did not stop independently or settled: complete=%d remaining=%s caller=%v callbacks=%v", completes, outcome.remaining, callerErr, callbackErrors)
			}
		})
	}
}

type benchmarkSettler struct{}

func (benchmarkSettler) complete(context.Context, string, int64, string) error { return nil }
func (benchmarkSettler) abandon(context.Context, string, int64, string, int64) error {
	return nil
}
func (benchmarkSettler) reject(context.Context, string, int64, string, string, string) error {
	return nil
}
func (benchmarkSettler) deferMsg(context.Context, string, int64, string) error { return nil }
func (benchmarkSettler) renew(context.Context, string, int64, string) error    { return nil }

func benchmarkReceiverProcess(b *testing.B, autoRenew, parallel bool) {
	settler := benchmarkSettler{}
	message := &Message{
		SequenceNumber: 1,
		LockedUntil:    time.Now().Add(time.Hour),
		queue:          "jobs",
		lockToken:      "benchmark-token",
		s:              settler,
	}
	opts := []ReceiverOption(nil)
	if autoRenew {
		opts = append(opts, WithAutoRenew())
	}
	receiver := newReceiver(nil, "jobs", opts)
	handler := func(context.Context, *Message) error { return nil }
	fail := func(err error) { panic(err) }
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	if parallel {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				receiver.process(ctx, message, handler, fail)
			}
		})
		return
	}
	for i := 0; i < b.N; i++ {
		receiver.process(ctx, message, handler, fail)
	}
}

// BenchmarkReceiverProcess isolates the managed receiver's local lifecycle
// cost. The long lease prevents network renewal, so AutoRenew measures only the
// goroutine cancellation and pre-settlement join rather than broker latency.
func BenchmarkReceiverProcess(b *testing.B) {
	b.Run("manual", func(b *testing.B) {
		benchmarkReceiverProcess(b, false, false)
	})
	b.Run("auto-renew-idle", func(b *testing.B) {
		benchmarkReceiverProcess(b, true, false)
	})
	b.Run("auto-renew-idle-parallel", func(b *testing.B) {
		benchmarkReceiverProcess(b, true, true)
	})
}

const sustainedReceiverMessages = 20000

type sustainedReceiveSource struct {
	mu     sync.Mutex
	next   int64
	total  int64
	queue  string
	cancel context.CancelFunc

	completed  []uint32
	settled    int64
	renewed    int64
	unexpected int64
}

func (s *sustainedReceiveSource) receiveOne(ctx context.Context, queue string, max int, _ int64, _ receiveMode, _ string) ([]*Message, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	remaining := s.total - s.next
	if remaining <= 0 {
		s.mu.Unlock()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	count := int64(max)
	if count > remaining {
		count = remaining
	}
	start := s.next + 1
	s.next += count
	s.mu.Unlock()

	if queue != s.queue {
		atomic.AddInt64(&s.unexpected, 1)
	}
	deadline := time.Now().Add(time.Hour)
	messages := make([]*Message, count)
	for i := range messages {
		sequence := start + int64(i)
		messages[i] = &Message{
			SequenceNumber: sequence,
			Body:           []byte("sentinel"),
			LockedUntil:    deadline,
			queue:          queue,
			lockToken:      "soak-" + strconv.FormatInt(sequence, 10),
			s:              s,
		}
	}
	return messages, nil
}

func (s *sustainedReceiveSource) complete(_ context.Context, queue string, seq int64, token string) error {
	if seq <= 0 || seq > s.total || queue != s.queue || token != "soak-"+strconv.FormatInt(seq, 10) {
		atomic.AddInt64(&s.unexpected, 1)
	} else {
		atomic.AddUint32(&s.completed[seq], 1)
	}
	if atomic.AddInt64(&s.settled, 1) == s.total {
		s.cancel()
	}
	return nil
}

func (s *sustainedReceiveSource) abandon(context.Context, string, int64, string, int64) error {
	atomic.AddInt64(&s.unexpected, 1)
	return nil
}

func (s *sustainedReceiveSource) reject(context.Context, string, int64, string, string, string) error {
	atomic.AddInt64(&s.unexpected, 1)
	return nil
}

func (s *sustainedReceiveSource) deferMsg(context.Context, string, int64, string) error {
	atomic.AddInt64(&s.unexpected, 1)
	return nil
}

func (s *sustainedReceiveSource) renew(context.Context, string, int64, string) error {
	atomic.AddInt64(&s.renewed, 1)
	return nil
}

// TestReceiverSustainedLifecycle is a bounded CI soak. It exercises the same
// Receiver.Run instance through enough message lifecycles to expose retained
// workers, crossed settlement identities, or missing terminal joins without
// relying on unstable process-RSS thresholds.
func TestReceiverSustainedLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	source := &sustainedReceiveSource{
		total:     sustainedReceiverMessages,
		queue:     "sentinel-subscription",
		cancel:    cancel,
		completed: make([]uint32, sustainedReceiverMessages+1),
	}
	handled := make([]uint32, sustainedReceiverMessages+1)
	var handledCount int64
	receiver := newReceiver(source, source.queue, []ReceiverOption{
		WithConcurrency(32),
		WithPrefetch(32),
		WithAutoRenew(),
	})

	err := receiver.Run(ctx, func(_ context.Context, message *Message) error {
		if message.SequenceNumber <= 0 || message.SequenceNumber > sustainedReceiverMessages {
			atomic.AddInt64(&source.unexpected, 1)
			return nil
		}
		atomic.AddUint32(&handled[message.SequenceNumber], 1)
		atomic.AddInt64(&handledCount, 1)
		return nil
	})
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("receiver soak timed out: handled=%d completed=%d want=%d",
			atomic.LoadInt64(&handledCount), atomic.LoadInt64(&source.settled), sustainedReceiverMessages)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if got := atomic.LoadInt64(&source.settled); got != sustainedReceiverMessages {
		t.Fatalf("completed messages = %d, want %d", got, sustainedReceiverMessages)
	}
	if got := atomic.LoadInt64(&source.renewed); got != 0 {
		t.Fatalf("unexpected renewals = %d", got)
	}
	if got := atomic.LoadInt64(&source.unexpected); got != 0 {
		t.Fatalf("unexpected operations = %d", got)
	}
	for seq := 1; seq <= sustainedReceiverMessages; seq++ {
		if got := atomic.LoadUint32(&handled[seq]); got != 1 {
			t.Fatalf("handler count for sequence %d = %d, want 1", seq, got)
		}
		if got := atomic.LoadUint32(&source.completed[seq]); got != 1 {
			t.Fatalf("Complete count for sequence %d = %d, want 1", seq, got)
		}
	}
}

// ─── bounded settlement confirmation budget ───

// settlementClock advances context deadlines and retry waits without depending
// on scheduler timing or sleeping through multi-second remote confirmations.
type settlementClock struct {
	mu       sync.Mutex
	now      time.Time
	contexts []*settlementTestContext
	timeouts []time.Duration
}
type settlementTestContext struct {
	clock    *settlementClock
	parent   context.Context
	deadline time.Time
	done     chan struct{}
	err      error
}

func (c *settlementTestContext) Deadline() (time.Time, bool) { return c.deadline, true }
func (c *settlementTestContext) Done() <-chan struct{}       { return c.done }
func (c *settlementTestContext) Err() error {
	c.clock.mu.Lock()
	err := c.err
	c.clock.mu.Unlock()
	if err != nil {
		return err
	}
	return c.parent.Err()
}
func (c *settlementTestContext) Value(key interface{}) interface{} { return c.parent.Value(key) }
func (c *settlementClock) withTimeout(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	c.mu.Lock()
	deadline := c.now.Add(d)
	if limit, ok := parent.Deadline(); ok && limit.Before(deadline) {
		deadline = limit
	}
	ctx := &settlementTestContext{clock: c, parent: parent, deadline: deadline, done: make(chan struct{})}
	c.contexts = append(c.contexts, ctx)
	c.timeouts = append(c.timeouts, d)
	c.mu.Unlock()
	return ctx, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if ctx.err == nil {
			ctx.err = context.Canceled
			close(ctx.done)
		}
	}
}
func (c *settlementClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for _, ctx := range c.contexts {
		if ctx.err == nil && !ctx.deadline.After(c.now) {
			ctx.err = context.DeadlineExceeded
			close(ctx.done)
		}
	}
}
func (c *settlementClock) time() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *settlementClock) wait(ctx context.Context, d time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := deadline.Sub(c.time()); remaining < d {
			d = remaining
		}
	}
	c.advance(d)
	return ctx.Err() == nil
}
func useSettlementClock(r *Receiver) *settlementClock {
	c := &settlementClock{now: time.Now()}
	r.settlement.withTimeout = c.withTimeout
	r.settlement.wait = c.wait
	return c
}

type settlementIdentitySource struct {
	*fakeReceiveSource
	settle     func(context.Context) error
	identities []settleRecord
}

func (s *settlementIdentitySource) complete(ctx context.Context, queue string, seq int64, token string) error {
	s.identities = append(s.identities, settleRecord{op: "complete", queue: queue, seq: seq, token: token})
	return s.settle(ctx)
}
func (s *settlementIdentitySource) abandon(ctx context.Context, queue string, seq int64, token string, delay int64) error {
	s.identities = append(s.identities, settleRecord{op: "abandon", queue: queue, seq: seq, token: token, delay: delay})
	return s.settle(ctx)
}

func settlementBudgetSource() *settlementIdentitySource {
	base := &fakeReceiveSource{}
	source := &settlementIdentitySource{fakeReceiveSource: base}
	base.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
		if call == 1 {
			message := base.message(42)
			message.s = source
			return []*Message{message}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return source
}

func TestReceiverSettlementSlowConfirmationBudget(t *testing.T) {
	for _, operation := range []string{"complete", "abandon"} {
		t.Run(operation, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			source := settlementBudgetSource()
			observed, handlers, attempts, effects := 0, 0, 0, 0
			r := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(error) { observed++; cancel() })})
			clock := useSettlementClock(r)
			source.settle = func(callCtx context.Context) error {
				attempts++
				clock.advance(3 * time.Second)
				if err := callCtx.Err(); err != nil {
					return err
				}
				if attempts == 1 {
					effects++
					return io.EOF
				}
				cancel()
				return nil
			}
			err := r.Run(ctx, func(context.Context, *Message) error {
				handlers++
				if operation == "abandon" {
					return errors.New("handler failure")
				}
				return nil
			})
			if !errors.Is(err, context.Canceled) || observed != 0 || handlers != 1 || attempts != 2 || effects != 1 {
				t.Fatalf("Run=%v observed=%d handlers=%d attempts=%d effects=%d", err, observed, handlers, attempts, effects)
			}
			if len(source.identities) != 2 || source.identities[0] != source.identities[1] || source.identities[0].op != operation {
				t.Fatalf("settlement identity changed: %+v", source.identities)
			}
			if len(clock.timeouts) != 3 || clock.timeouts[0] != 30*time.Second || clock.timeouts[1] != 15*time.Second || clock.timeouts[2] != 15*time.Second {
				t.Fatalf("total/attempt budgets=%v, want 30s/15s/15s", clock.timeouts)
			}
			for _, ctx := range clock.contexts {
				if ctx.Err() == nil {
					t.Error("confirmation context timer was not released")
				}
			}
		})
	}
}

func TestReceiverSettlementEightSecondConfirmationReplay(t *testing.T) {
	for _, operation := range []string{"complete", "abandon"} {
		t.Run(operation, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			source := settlementBudgetSource()
			observed, handlers, attempts, effects := 0, 0, 0, 0
			r := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(error) { observed++; cancel() })})
			r.jitter = func(d time.Duration) time.Duration { return d }
			clock := useSettlementClock(r)
			start := clock.time()
			source.settle = func(callCtx context.Context) error {
				attempts++
				elapsed := 8 * time.Second
				if effects == 0 {
					clock.advance(time.Second)
					effects++ // the first request commits before its response is lost
					elapsed -= time.Second
				}
				if deadline, ok := callCtx.Deadline(); ok && deadline.Sub(clock.time()) < elapsed {
					clock.advance(deadline.Sub(clock.time()))
					return callCtx.Err()
				}
				clock.advance(elapsed)
				if err := callCtx.Err(); err != nil {
					return err
				}
				if attempts == 1 {
					return io.EOF
				}
				cancel()
				return nil // exact replay confirms the existing receipt
			}
			err := r.Run(ctx, func(context.Context, *Message) error {
				handlers++
				if operation == "abandon" {
					return errors.New("handler failure")
				}
				return nil
			})
			if !errors.Is(err, context.Canceled) || observed != 0 || handlers != 1 || attempts != 2 || effects != 1 {
				t.Fatalf("Run=%v observed=%d handlers=%d attempts=%d effects=%d virtual_elapsed=%s", err, observed, handlers, attempts, effects, clock.time().Sub(start))
			}
			if len(source.identities) != 2 || source.identities[0] != source.identities[1] || source.identities[0].op != operation {
				t.Fatalf("settlement identity changed: %+v", source.identities)
			}
			if elapsed := clock.time().Sub(start); elapsed != 16*time.Second+r.settleBackoff {
				t.Fatalf("virtual elapsed=%s, want two 8-second requests and one retry wait", elapsed)
			}
			for _, callCtx := range clock.contexts {
				if callCtx.Err() == nil {
					t.Error("confirmation context timer was not released")
				}
			}
		})
	}
}

func TestReceiverSettlementCancellationJoinsConfirmation(t *testing.T) {
	for _, operation := range []string{"complete", "abandon"} {
		t.Run(operation, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			source := settlementBudgetSource()
			entered, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(release) })
			observed, handlers, attempts := 0, 0, 0
			r := newReceiver(source, "jobs", []ReceiverOption{WithErrorHandler(func(error) { observed++ })})
			clock := useSettlementClock(r)
			source.settle = func(callCtx context.Context) error {
				attempts++
				if attempts == 1 {
					if callCtx.Err() != nil {
						t.Error("Run cancellation canceled fresh cleanup context")
					}
					close(entered)
					<-release
				}
				clock.advance(8 * time.Second)
				if err := callCtx.Err(); err != nil {
					return err
				}
				if attempts == 1 {
					return io.EOF
				}
				return nil
			}
			done := make(chan error, 1)
			go func() {
				done <- r.Run(ctx, func(context.Context, *Message) error {
					handlers++
					cancel()
					if operation == "abandon" {
						return context.Canceled
					}
					return nil
				})
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("cleanup did not start")
			}
			select {
			case err := <-done:
				t.Fatalf("Run returned before cleanup was released: %v", err)
			default:
			}
			releaseOnce.Do(func() { close(release) })
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Run did not join cleanup")
			}
			if observed != 0 || handlers != 1 || attempts != 2 || len(source.identities) != 2 || source.identities[0] != source.identities[1] {
				t.Fatalf("observed=%d handlers=%d attempts=%d identities=%+v", observed, handlers, attempts, source.identities)
			}
		})
	}
}

func TestReceiverSettlementBudgetDoesNotInventUncertainty(t *testing.T) {
	r := newReceiver(nil, "q", nil)
	clock := useSettlementClock(r)
	ctx, cancel := clock.withTimeout(context.Background(), r.settlement.totalTimeout)
	defer cancel()
	err := r.retrySettlement(ctx, func(context.Context) error { clock.advance(30 * time.Second); return nil })
	if err != nil {
		t.Fatalf("confirmed acknowledgement replaced by deadline: %v", err)
	}
	ctx, cancel = clock.withTimeout(context.Background(), r.settlement.totalTimeout)
	defer cancel()
	clock.advance(30 * time.Second)
	calls := 0
	err = r.retrySettlement(ctx, func(context.Context) error { calls++; return nil })
	if calls != 0 || !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("pre-expired budget calls=%d err=%v", calls, err)
	}
}

func TestReceiverSettlementExhaustionPreservesLastCause(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"fast EOF", io.EOF}, {"HTTP 503 body is not permanent", &HTTPError{StatusCode: 503, cause: ErrPermissionDenied}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newReceiver(nil, "q", nil)
			clock := useSettlementClock(r)
			start := clock.time()
			ctx, cancel := clock.withTimeout(context.Background(), r.settlement.totalTimeout)
			defer cancel()
			attempts := 0
			err := r.retrySettlement(ctx, func(context.Context) error { attempts++; return tc.cause })
			if !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, tc.cause) {
				t.Fatalf("exhausted error=%v, want outcome unknown and original cause", err)
			}
			if attempts < 2 || clock.time().Sub(start) < 30*time.Second || clock.time().Sub(start) > 31*time.Second {
				t.Fatalf("attempts=%d elapsed=%s", attempts, clock.time().Sub(start))
			}
			if tc.name != "fast EOF" {
				var status *HTTPError
				if !errors.As(err, &status) || status.StatusCode != 503 {
					t.Fatal("HTTP error type lost")
				}
				fatal := false
				r.settleError(err, func(error) { fatal = true })
				if fatal {
					t.Fatal("transient status became permanent after wrapping")
				}
			}
		})
	}
}

func TestReceiverSettlementAttemptTimeoutAndPermanentBoundary(t *testing.T) {
	r := newReceiver(nil, "q", nil)
	r.jitter = func(d time.Duration) time.Duration { return d }
	clock := useSettlementClock(r)
	start := clock.time()
	ctx, cancel := clock.withTimeout(context.Background(), r.settlement.totalTimeout)
	defer cancel()
	attempts := 0
	var attemptBudgets []time.Duration
	err := r.retrySettlement(ctx, func(callCtx context.Context) error {
		attempts++
		deadline, _ := callCtx.Deadline()
		remaining := deadline.Sub(clock.time())
		if remaining <= 0 || remaining > 15*time.Second {
			t.Fatalf("attempt remaining=%s", remaining)
		}
		attemptBudgets = append(attemptBudgets, remaining)
		clock.advance(remaining)
		return callCtx.Err()
	})
	if attempts != 2 || clock.time().Sub(start) != 30*time.Second || !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("attempts=%d elapsed=%s err=%v", attempts, clock.time().Sub(start), err)
	}
	if attemptBudgets[0] != 15*time.Second || attemptBudgets[1] != 15*time.Second-r.settleBackoff {
		t.Fatalf("blackhole attempt budgets=%v, want first 15s and total-budget-clipped replay", attemptBudgets)
	}
	for _, terminal := range []error{ErrLockLost, ErrUnauthenticated, ErrInvalidArgument, &HTTPError{StatusCode: 403, cause: ErrPermissionDenied}} {
		r := newReceiver(nil, "q", nil)
		clock := useSettlementClock(r)
		ctx, cancel := clock.withTimeout(context.Background(), r.settlement.totalTimeout)
		got := r.retrySettlement(ctx, func(context.Context) error { clock.advance(30 * time.Second); return terminal })
		cancel()
		if got != terminal || errors.Is(got, ErrOutcomeUnknown) {
			t.Fatalf("terminal error wrapped: %v", got)
		}
	}
}

// ─── renew managed leases through terminal settlement confirmation ───

func TestRenewalHandoffStopDoesNotHideInFlightErrors(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response error
		want     error
		fatal    bool
		late     bool
	}{
		{"transient_with_live_lease", &HTTPError{StatusCode: 503}, nil, false, false},
		{"lock_lost", &HTTPError{StatusCode: 409, cause: ErrLockLost}, ErrLockLost, false, false},
		{"unauthenticated", &HTTPError{StatusCode: 401, cause: ErrUnauthenticated}, ErrUnauthenticated, true, false},
		{"permission_denied", &HTTPError{StatusCode: 403, cause: ErrPermissionDenied}, ErrPermissionDenied, true, false},
		{"late_ack_after_deadline", nil, ErrLockLost, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := &fakeReceiveSource{}
			source := &deadlineLeaseSource{fakeReceiveSource: base}
			m := base.message(1)
			started, release, stop := make(chan struct{}), make(chan struct{}), make(chan struct{})
			source.renewalLeaseFn = func(ctx context.Context, _ *Message) (renewalLease, error) {
				close(started)
				if tc.late {
					<-ctx.Done()
					return renewalLease{deadline: time.Now().Add(time.Hour), clockResolution: time.Millisecond}, nil
				}
				<-release
				return renewalLease{}, tc.response
			}
			observed := make(chan error, 2)
			order := make(chan string, 2)
			r := newReceiver(source, "q", []ReceiverOption{WithErrorHandler(func(err error) { order <- "notify"; observed <- err })})
			deadline := time.Now().Add(200 * time.Millisecond)
			state := renewalProgress{deadline: deadline, leaseLength: 200 * time.Millisecond, lease: renewalLease{deadline: deadline, clockResolution: time.Millisecond}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- r.renewLoop(ctx, m, func() {}, func(error) { order <- "fail" }, &state, false, stop) }()
			<-started
			// Order is deterministic: quiescence was requested before this RPC finished.
			close(stop)
			close(release)
			select {
			case outcome := <-done:
				if (outcome != nil) != (tc.want != nil) {
					t.Fatalf("renewal result=%v", outcome)
				}
			case <-time.After(time.Second):
				t.Fatal("stopped heartbeat did not finish its in-flight response")
			}
			if tc.want == nil {
				if len(observed) != 0 || len(order) != 0 {
					t.Fatal("live transient failure became terminal")
				}
				return
			}
			select {
			case err := <-observed:
				if !errors.Is(err, tc.want) {
					t.Fatalf("error=%v,want %v", err, tc.want)
				}
			default:
				t.Fatal("quiescence swallowed an in-flight failure")
			}
			if tc.fatal {
				if <-order != "fail" || <-order != "notify" {
					t.Fatal("permanent failure ordering changed")
				}
			} else if <-order != "notify" || len(order) != 0 {
				t.Fatal("advisory loss became fatal")
			}
		})
	}
}

func TestSettlementHandoffRetainsLeaseAfterTransientRenewalFailure(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	message := base.message(1)
	message.LockedUntil = time.Now().Add(500 * time.Millisecond)
	message.localLeaseDeadline = message.LockedUntil
	message.leaseClockResolution = time.Millisecond
	started, handoffStarted, allowError, settlingRenewed := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls int32
	source.renewalLeaseFn = func(ctx context.Context, _ *Message) (renewalLease, error) {
		switch atomic.AddInt32(&calls, 1) {
		case 1:
			return renewalLease{deadline: time.Now().Add(500 * time.Millisecond), clockResolution: time.Millisecond}, nil
		case 2:
			close(started)
			<-allowError
			return renewalLease{}, &HTTPError{StatusCode: 503}
		default:
			close(settlingRenewed)
			return renewalLease{deadline: time.Now().Add(time.Hour), clockResolution: time.Millisecond}, nil
		}
	}
	base.settleFn = func(settleRecord, int) error {
		ctx := context.Background()
		select {
		case <-settlingRenewed:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	observed := make(chan error, 2)
	r := newReceiver(source, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { observed <- err })})
	var once sync.Once
	r.settlement.withTimeout = func(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
		once.Do(func() { close(handoffStarted) })
		return context.WithTimeout(ctx, d)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(context.Background(), message, func(context.Context, *Message) error { <-started; return nil }, func(error) {})
	}()
	<-handoffStarted
	close(allowError)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handoff did not preserve a live confirmed lease after a transient renewal error")
	}
	if atomic.LoadInt32(&calls) != 3 || len(observed) != 0 {
		t.Fatalf("renew calls/errors=%d/%d", atomic.LoadInt32(&calls), len(observed))
	}
}

func TestSettlementHandoffPreservesFinalRenewalFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		response  error
		want      error
		permanent bool
		late      bool
	}{
		{"lock_lost", &HTTPError{StatusCode: 409, cause: ErrLockLost}, ErrLockLost, false, false},
		{"unauthenticated", &HTTPError{StatusCode: 401, cause: ErrUnauthenticated}, ErrUnauthenticated, true, false},
		{"permission_denied", &HTTPError{StatusCode: 403, cause: ErrPermissionDenied}, ErrPermissionDenied, true, false},
		{"late_ack_after_attempt_deadline", nil, ErrLockLost, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := &fakeReceiveSource{}
			source := &deadlineLeaseSource{fakeReceiveSource: base}
			message := base.message(1)
			message.LockedUntil = time.Now().Add(500 * time.Millisecond)
			message.localLeaseDeadline = message.LockedUntil
			message.leaseClockResolution = time.Millisecond
			started, handlerReturned, allowReturn := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var calls, settled int32
			source.renewalLeaseFn = func(ctx context.Context, _ *Message) (renewalLease, error) {
				if atomic.AddInt32(&calls, 1) == 1 {
					return renewalLease{deadline: time.Now().Add(200 * time.Millisecond), clockResolution: time.Millisecond}, nil
				}
				close(started)
				if tc.late {
					<-ctx.Done()
					return renewalLease{deadline: time.Now().Add(time.Hour), clockResolution: time.Millisecond}, nil
				}
				<-allowReturn
				return renewalLease{}, tc.response
			}
			base.settleFn = func(settleRecord, int) error { atomic.AddInt32(&settled, 1); return nil }
			observed := make(chan error, 2)
			order := make(chan string, 2)
			r := newReceiver(source, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { order <- "notify"; observed <- err })})
			done := make(chan struct{})
			go func() {
				defer close(done)
				r.process(context.Background(), message, func(context.Context, *Message) error { <-started; close(handlerReturned); return nil }, func(error) { order <- "fail" })
			}()
			<-handlerReturned
			close(allowReturn)
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("handoff failed to join terminal renewal")
			}
			select {
			case err := <-observed:
				if !errors.Is(err, tc.want) {
					t.Fatalf("renewal error=%v, want %v", err, tc.want)
				}
			default:
				t.Fatal("handoff swallowed terminal renewal error")
			}
			if atomic.LoadInt32(&settled) != 0 || len(observed) != 0 {
				t.Fatal("handoff settled after failure or duplicated notification")
			}
			if tc.permanent {
				if <-order != "fail" || <-order != "notify" {
					t.Fatal("permanent failure was not observed before notification")
				}
			} else if <-order != "notify" || len(order) != 0 {
				t.Fatal("advisory renewal failure became fatal")
			}
		})
	}
}

func TestSettlementHandoffSharesConfirmationBudget(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	message := base.message(1)
	message.LockedUntil = time.Now().Add(500 * time.Millisecond)
	message.localLeaseDeadline = message.LockedUntil
	message.leaseClockResolution = time.Millisecond
	started, canceled, allowExit := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls, settled, budgets int32
	source.renewalLeaseFn = func(ctx context.Context, _ *Message) (renewalLease, error) {
		if atomic.AddInt32(&calls, 1) == 1 {
			return renewalLease{deadline: time.Now().Add(time.Second), clockResolution: time.Millisecond}, nil
		}
		close(started)
		<-ctx.Done()
		close(canceled)
		<-allowExit
		return renewalLease{deadline: time.Now().Add(time.Hour), clockResolution: time.Millisecond}, nil
	}
	base.settleFn = func(settleRecord, int) error { atomic.AddInt32(&settled, 1); return nil }
	observed := make(chan error, 2)
	r := newReceiver(source, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { observed <- err })})
	r.settlement.totalTimeout = 30 * time.Millisecond
	r.settlement.withTimeout = func(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
		if d == r.settlement.totalTimeout {
			atomic.AddInt32(&budgets, 1)
		}
		return context.WithTimeout(ctx, d)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(context.Background(), message, func(context.Context, *Message) error { <-started; return nil }, func(error) {})
	}()
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		close(allowExit)
		t.Fatal("handoff did not cancel at the shared confirmation deadline")
	}
	select {
	case <-done:
		close(allowExit)
		t.Fatal("handoff deadline released its worker before renewal joined")
	case <-time.After(20 * time.Millisecond):
	}
	close(allowExit)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handoff did not join after cancellation")
	}
	if atomic.LoadInt32(&budgets) != 1 || atomic.LoadInt32(&settled) != 0 {
		t.Fatal("handoff reset its budget or attempted settlement after exhaustion")
	}
	select {
	case err := <-observed:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("handoff deadline error=%v", err)
		}
	default:
		t.Fatal("exhausted confirmation budget was silent")
	}
}

func TestSettlementHandoffFinishesHealthyRenewal(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	message := base.message(1)
	message.LockedUntil = time.Now().Add(500 * time.Millisecond)
	message.localLeaseDeadline = message.LockedUntil
	message.leaseClockResolution = time.Millisecond
	started, handlerReturned, allowReturn, exited := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	canceled := make(chan struct{}, 1)
	var calls int32
	source.renewalLeaseFn = func(ctx context.Context, _ *Message) (renewalLease, error) {
		switch atomic.AddInt32(&calls, 1) {
		case 1:
			return renewalLease{deadline: time.Now().Add(time.Second), clockResolution: time.Millisecond}, nil
		case 2:
			close(started)
			select {
			case <-ctx.Done():
				canceled <- struct{}{}
			case <-allowReturn:
			}
			close(exited)
			return renewalLease{deadline: time.Now().Add(time.Hour), clockResolution: time.Millisecond}, nil
		default:
			return renewalLease{deadline: time.Now().Add(time.Hour), clockResolution: time.Millisecond}, nil
		}
	}
	var settled int32
	base.settleFn = func(_ settleRecord, _ int) error {
		ctx := context.Background()
		select {
		case <-exited:
		default:
			t.Error("Complete preceded renewal join")
		}
		atomic.AddInt32(&settled, 1)
		// A fresh confirmed lease must replace the old short schedule during handoff.
		select {
		case <-time.After(700 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	observed := make(chan error, 4)
	r := newReceiver(source, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { observed <- err })})
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(context.Background(), message, func(context.Context, *Message) error { <-started; close(handlerReturned); return nil }, func(error) {})
	}()
	<-handlerReturned
	select {
	case <-canceled:
		close(allowReturn)
		<-done
		t.Fatal("normal handoff canceled a healthy in-flight renewal")
	case <-time.After(20 * time.Millisecond):
	}
	close(allowReturn)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("healthy renewal did not join before settlement")
	}
	if atomic.LoadInt32(&calls) != 2 || atomic.LoadInt32(&settled) != 1 || len(observed) != 0 {
		t.Fatalf("renew/settle/errors = %d/%d/%d", atomic.LoadInt32(&calls), atomic.LoadInt32(&settled), len(observed))
	}
}

func TestSettlementHandoffAfterRunCancellationJoinsRenewAndRetainsConfirmedLease(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	message := base.message(1)
	message.LockedUntil = time.Now().Add(500 * time.Millisecond)
	message.localLeaseDeadline = message.LockedUntil
	message.leaseClockResolution = time.Millisecond
	secondStarted, secondCanceled, allowSecond := make(chan struct{}), make(chan struct{}), make(chan struct{})
	thirdStarted, completeStarted := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(allowSecond) }) }
	defer release()
	var calls int32
	source.renewalLeaseFn = func(ctx context.Context, _ *Message) (renewalLease, error) {
		var deadline time.Time
		switch atomic.AddInt32(&calls, 1) {
		case 1:
			deadline = time.Now().Add(time.Second)
		case 2:
			close(secondStarted)
			<-ctx.Done()
			close(secondCanceled)
			<-allowSecond
			deadline = time.Now().Add(time.Hour)
		default:
			close(thirdStarted)
			deadline = time.Now().Add(2 * time.Second)
		}
		return renewalLease{deadline: deadline, clockResolution: time.Millisecond}, nil
	}
	base.settleFn = func(settleRecord, int) error {
		close(completeStarted)
		select {
		case <-thirdStarted:
			return nil
		case <-time.After(2 * time.Second):
			return ErrInvalidArgument
		}
	}
	var observed int32
	r := newReceiver(source, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		atomic.AddInt32(&observed, 1)
		t.Errorf("handoff error: %v", err)
	})})
	ctx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(ctx, message, func(context.Context, *Message) error { <-secondStarted; cancelRun(); return nil }, func(error) {})
	}()
	select {
	case <-secondCanceled:
	case <-time.After(3 * time.Second):
		t.Fatal("handling renewal did not observe handoff cancellation")
	}
	select {
	case <-completeStarted:
		t.Fatal("settlement ran before the handling renewal joined")
	case <-time.After(20 * time.Millisecond):
	}
	release()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("settlement did not use the last confirmed lease after handoff")
	}
	if atomic.LoadInt32(&calls) != 3 || atomic.LoadInt32(&observed) != 0 {
		t.Fatal("handoff lost the confirmed lease or accepted a canceled late renewal")
	}
}

func TestHandlingRenewalGoexitCancelsHandlerAndSkipsSettlement(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	message := base.message(1)
	message.LockedUntil = time.Now().Add(500 * time.Millisecond)
	message.localLeaseDeadline = message.LockedUntil
	message.leaseClockResolution = time.Millisecond
	var goexited int32
	source.renewalLeaseFn = func(context.Context, *Message) (renewalLease, error) {
		atomic.StoreInt32(&goexited, 1)
		runtime.Goexit()
		return renewalLease{}, nil
	}
	observed := make(chan error, 4)
	r := newReceiver(source, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { observed <- err })})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(ctx, message, func(handlerCtx context.Context, _ *Message) error { <-handlerCtx.Done(); return handlerCtx.Err() }, func(error) {})
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handling heartbeat Goexit did not cancel and join its handler")
	}
	if atomic.LoadInt32(&goexited) != 1 {
		t.Fatal("test did not exercise transport Goexit")
	}
	select {
	case err := <-observed:
		if !errors.Is(err, ErrLockLost) {
			t.Fatalf("aborted heartbeat=%v, want LockLost", err)
		}
	default:
		t.Fatal("aborted handling heartbeat was silent")
	}
	if len(base.settleSnapshot()) != 0 {
		t.Fatal("aborted heartbeat authorized settlement")
	}
}

func TestSettlementRenewalGoexitDoesNotStrandJoin(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	message := base.message(1)
	message.LockedUntil = time.Now().Add(500 * time.Millisecond)
	message.localLeaseDeadline = message.LockedUntil
	message.leaseClockResolution = time.Millisecond
	started := make(chan struct{})
	source.renewalLeaseFn = func(context.Context, *Message) (renewalLease, error) {
		close(started)
		runtime.Goexit()
		return renewalLease{}, nil
	}
	base.settleFn = func(settleRecord, int) error { <-started; return nil }
	r := newReceiver(source, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { t.Errorf("unexpected error: %v", err) })})
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(context.Background(), message, func(context.Context, *Message) error { return nil }, func(error) {})
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("heartbeat Goexit stranded settlement join")
	}
}

func TestSettlementHeartbeatPermanentFailureStopsRunBeforeNotification(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &deadlineLeaseSource{fakeReceiveSource: base}
	message := base.message(1)
	message.LockedUntil = time.Now().Add(500 * time.Millisecond)
	message.localLeaseDeadline = message.LockedUntil
	message.leaseClockResolution = time.Millisecond
	notifyEntered, releaseNotify := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseNotify) }) }
	defer release()
	var receiveContext context.Context
	base.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
		if call == 1 {
			receiveContext = ctx
			return []*Message{message}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	source.renewalLeaseFn = func(context.Context, *Message) (renewalLease, error) { return renewalLease{}, ErrPermissionDenied }
	base.settleFn = func(settleRecord, int) error { <-notifyEntered; return nil }
	var notifications int32
	r := newReceiver(source, "q", []ReceiverOption{WithAutoRenew(), WithConcurrency(1), WithErrorHandler(func(err error) {
		if !errors.Is(err, ErrPermissionDenied) {
			t.Errorf("unexpected error: %v", err)
		}
		if receiveContext == nil || receiveContext.Err() == nil {
			t.Error("Run was not stopped before the permanent renewal notification")
		}
		atomic.AddInt32(&notifications, 1)
		close(notifyEntered)
		<-releaseNotify
	})})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx, func(context.Context, *Message) error { return nil }) }()
	select {
	case <-notifyEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("settlement heartbeat did not report its permanent failure")
	}
	calls := len(base.receiveSnapshot())
	select {
	case <-done:
		t.Fatal("Run returned before the notifying heartbeat joined")
	case <-time.After(20 * time.Millisecond):
	}
	if len(base.receiveSnapshot()) != calls {
		t.Fatal("claim started after permanent renewal failure")
	}
	release()
	select {
	case err := <-done:
		if !errors.Is(err, ErrPermissionDenied) {
			t.Fatalf("Run=%v, want original permanent renewal failure", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not join after notification returned")
	}
	if atomic.LoadInt32(&notifications) != 1 {
		t.Fatal("permanent heartbeat failure was not reported exactly once")
	}
}

func TestSettlementPanicAndGoexitJoinHeartbeat(t *testing.T) {
	for _, goexit := range []bool{false, true} {
		name := "panic"
		if goexit {
			name = "Goexit"
		}
		t.Run(name, func(t *testing.T) {
			base := &fakeReceiveSource{}
			source := &deadlineLeaseSource{fakeReceiveSource: base}
			message := base.message(1)
			message.LockedUntil = time.Now().Add(500 * time.Millisecond)
			message.localLeaseDeadline = message.LockedUntil
			message.leaseClockResolution = time.Millisecond
			started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			defer unblock()
			source.renewalLeaseFn = func(ctx context.Context, _ *Message) (renewalLease, error) {
				close(started)
				<-ctx.Done()
				close(canceled)
				<-release
				return renewalLease{}, ctx.Err()
			}
			base.settleFn = func(settleRecord, int) error {
				<-started
				if goexit {
					runtime.Goexit()
				}
				panic("controlled settlement panic")
			}
			r := newReceiver(source, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { t.Errorf("unexpected error: %v", err) })})
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer func() { _ = recover() }()
				r.process(context.Background(), message, func(context.Context, *Message) error { return nil }, func(error) {})
			}()
			select {
			case <-canceled:
			case <-time.After(3 * time.Second):
				t.Fatal("settlement unwind did not cancel its heartbeat")
			}
			select {
			case <-done:
				t.Fatal("settlement unwind returned before its heartbeat exited")
			case <-time.After(20 * time.Millisecond):
			}
			unblock()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("settlement unwind failed to join heartbeat")
			}
		})
	}
}

func TestSettlementRenewalLossIsResolvedByFinalSettlement(t *testing.T) {
	for _, outcome := range []string{"confirmed", "replayed", "lock lost", "unknown"} {
		t.Run(outcome, func(t *testing.T) {
			base := &fakeReceiveSource{}
			source := &deadlineLeaseSource{fakeReceiveSource: base}
			message := base.message(1)
			message.LockedUntil = time.Now().Add(500 * time.Millisecond)
			message.localLeaseDeadline = message.LockedUntil
			message.leaseClockResolution = time.Millisecond
			renewLost := make(chan struct{})
			var once sync.Once
			source.renewalLeaseFn = func(context.Context, *Message) (renewalLease, error) {
				once.Do(func() { close(renewLost) })
				return renewalLease{}, ErrLockLost
			}
			attempts := 0
			complete := func(context.Context) error {
				attempts++
				select {
				case <-renewLost:
				case <-time.After(2 * time.Second):
					return ErrInvalidArgument
				}
				switch outcome {
				case "confirmed":
					return nil
				case "replayed":
					if attempts == 1 {
						return errors.New("lost committed settlement acknowledgement")
					}
					return nil
				case "lock lost":
					return ErrLockLost
				default:
					return errors.New("settlement response unavailable")
				}
			}
			base.settleFn = func(record settleRecord, _ int) error {
				if record.op != "complete" {
					return ErrInvalidArgument
				}
				return complete(context.Background())
			}
			var mu sync.Mutex
			var observed []error
			r := newReceiver(source, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
				mu.Lock()
				observed = append(observed, err)
				mu.Unlock()
			})})
			if outcome == "unknown" {
				r.settlement.totalTimeout = 350 * time.Millisecond
				r.settlement.attemptTimeout = 100 * time.Millisecond
			}
			handlers := 0
			r.process(context.Background(), message, func(context.Context, *Message) error { handlers++; return nil }, func(error) { t.Error("ownership loss must not stop Run") })
			select {
			case <-renewLost:
			default:
				t.Fatal("settlement did not overlap an ownership-losing heartbeat")
			}
			mu.Lock()
			defer mu.Unlock()
			if handlers != 1 {
				t.Fatal("handler repeated")
			}
			if outcome == "confirmed" || outcome == "replayed" {
				if outcome == "replayed" && attempts != 2 {
					t.Fatal("settlement did not replay after the lost acknowledgement")
				}
				if outcome == "replayed" {
					records := base.settleSnapshot()
					if len(records) != 2 || records[0] != records[1] {
						t.Fatal("settlement replay changed its exact request identity")
					}
				}
				if len(observed) != 0 {
					t.Fatalf("own settlement loss was reported: %v", observed)
				}
				return
			}
			if len(observed) != 1 {
				t.Fatalf("observed %d errors, want the single final settlement outcome", len(observed))
			}
			if outcome == "lock lost" {
				if !errors.Is(observed[0], ErrLockLost) {
					t.Fatalf("final error = %v, want lock lost", observed[0])
				}
			} else if !errors.Is(observed[0], ErrOutcomeUnknown) || errors.Is(observed[0], ErrLockLost) {
				t.Fatalf("unconfirmed settlement lost Unknown identity: %v", observed[0])
			}
		})
	}
}

// This standard-library-only fenced source mirrors the real-broker test in the
// main repository. Complete is delayed before its effect, past the old lease.
func TestReceiverRenewsUntilSettlementConfirmed(t *testing.T) {
	for _, cancelDuringSettlement := range []bool{false, true} {
		name := "normal"
		if cancelDuringSettlement {
			name = "Run canceled during settlement"
		}
		t.Run(name, func(t *testing.T) {
			base := &fakeReceiveSource{}
			source := &deadlineLeaseSource{fakeReceiveSource: base}
			message := base.message(1)
			message.LockedUntil = time.Now().Add(time.Second)
			message.localLeaseDeadline = message.LockedUntil
			message.leaseClockResolution = time.Millisecond
			var mu sync.Mutex
			deadline := message.LockedUntil
			var renewals, handlers int32
			source.renewalLeaseFn = func(context.Context, *Message) (renewalLease, error) {
				mu.Lock()
				defer mu.Unlock()
				if !deadline.After(time.Now()) {
					return renewalLease{}, ErrLockLost
				}
				deadline = time.Now().Add(time.Second)
				atomic.AddInt32(&renewals, 1)
				return renewalLease{deadline: deadline, clockResolution: time.Millisecond}, nil
			}
			base.receiveFn = func(ctx context.Context, call int, _ receiveRecord) ([]*Message, error) {
				if call == 1 {
					return []*Message{message}, nil
				}
				<-ctx.Done()
				return nil, ctx.Err()
			}
			started, ack := make(chan struct{}), make(chan struct{})
			base.settleFn = func(record settleRecord, _ int) error {
				if record.op != "complete" {
					return errors.New("unexpected settlement")
				}
				close(started)
				time.Sleep(1250 * time.Millisecond)
				mu.Lock()
				defer mu.Unlock()
				if !deadline.After(time.Now()) {
					return ErrLockLost
				}
				close(ack)
				return nil
			}
			ctx, cancel := context.WithCancel(context.Background())
			observed := make(chan error, 8)
			runDone := make(chan error, 1)
			receiver := newReceiver(source, "jobs", []ReceiverOption{WithAutoRenew(), WithConcurrency(1), WithErrorHandler(func(err error) { observed <- err })})
			go func() {
				runDone <- receiver.Run(ctx, func(context.Context, *Message) error { atomic.AddInt32(&handlers, 1); return nil })
			}()
			defer func() {
				cancel()
				select {
				case err := <-runDone:
					if !errors.Is(err, context.Canceled) {
						t.Errorf("Run = %v, want context.Canceled", err)
					}
				case <-time.After(5 * time.Second):
					t.Error("Run did not join settlement and renewal")
				}
			}()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("Complete did not start")
			}
			if cancelDuringSettlement {
				cancel()
			}
			select {
			case <-ack:
			case err := <-observed:
				t.Fatalf("live token lost while Complete was waiting: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("Complete was not confirmed")
			}
			if atomic.LoadInt32(&handlers) != 1 || atomic.LoadInt32(&renewals) == 0 {
				t.Fatal("handler repeated or no settlement-phase renewal ran")
			}
			select {
			case err := <-observed:
				t.Fatalf("unexpected receiver error: %v", err)
			default:
			}
		})
	}
}

// ─── batched and ordered initial lease confirmation ───

// TestReceiverInitialConfirmationBatchFitsSharedLease models one remote writer
// already occupied for 400ms followed by 350ms renewal statements. Four
// separately confirmed deliveries cannot all fit their original 1.5s lease;
// one set-based confirmation can, without relaxing an item's watchdog.
func TestReceiverInitialConfirmationBatchFitsSharedLease(t *testing.T) {
	const messages = 4
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var mu sync.Mutex
	var receiveCalls, renewalRequests, handlerCalls, completeCalls int
	var batchSizes []int
	var observed []error
	deadlines := make(map[int64]time.Time)
	handled := make(map[int64]int)
	completed := make(map[int64]int)
	writePermit := make(chan struct{}, 1)
	writePermit <- struct{}{}
	var occupied sync.Once
	allComplete := make(chan struct{})
	failed := make(chan error, 1)
	serverStop := make(chan struct{})
	writeJSON := func(w http.ResponseWriter, started time.Time, value interface{}) {
		now := time.Now()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(now.UnixNano()/int64(time.Millisecond), 10))
		w.Header().Set(wire.ServerElapsedHeader, strconv.FormatInt(now.Sub(started).Nanoseconds()/int64(time.Millisecond), 10))
		_ = json.NewEncoder(w).Encode(value)
	}
	wait := func(call context.Context, duration time.Duration) bool {
		timer := time.NewTimer(duration)
		defer timer.Stop()
		select {
		case <-timer.C:
			return true
		case <-call.Done():
			return false
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		started := time.Now()
		switch req.URL.Path {
		case wire.PathReceive:
			var receive wire.ReceiveRequest
			if err := json.NewDecoder(req.Body).Decode(&receive); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			receiveCalls++
			call := receiveCalls
			mu.Unlock()
			if call == 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(wire.ErrorBody{Code: "unavailable", Message: "retry the same receive attempt"})
				return
			}
			if call > 2 {
				select {
				case <-req.Context().Done():
				case <-serverStop:
				}
				return
			}
			deadline := time.Now().Add(1500 * time.Millisecond)
			response := wire.ReceiveResponse{}
			mu.Lock()
			for i := 1; i <= messages; i++ {
				sequence := int64(i)
				deadlines[sequence] = deadline
				response.Messages = append(response.Messages, wire.Message{SeqNumber: sequence, LockToken: fmt.Sprintf("token-%d", i), DeliveryCount: 1, MessageID: fmt.Sprintf("message-%d", i), Body: []byte(fmt.Sprintf("payload-%d", i)), LockedUntilMs: deadline.UnixNano() / int64(time.Millisecond)})
			}
			mu.Unlock()
			writeJSON(w, started, response)
		case wire.PathRenewBatch:
			var request wire.RenewBatchRequest
			if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			mu.Lock()
			renewalRequests++
			batchSizes = append(batchSizes, len(request.Messages))
			mu.Unlock()
			select {
			case <-writePermit:
			case <-req.Context().Done():
				return
			}
			defer func() { writePermit <- struct{}{} }()
			ready := true
			occupied.Do(func() { ready = wait(req.Context(), 400*time.Millisecond) })
			if !ready || !wait(req.Context(), 350*time.Millisecond) {
				return
			}
			response := wire.RenewBatchResponse{}
			now := time.Now()
			mu.Lock()
			for _, item := range request.Messages {
				result := wire.SettleItemResult{SeqNumber: item.SeqNumber}
				if item.LockToken == fmt.Sprintf("token-%d", item.SeqNumber) && deadlines[item.SeqNumber].After(now) {
					result.Ok = true
					deadlines[item.SeqNumber] = now.Add(3 * time.Second)
					result.LockedUntilMs = deadlines[item.SeqNumber].UnixNano() / int64(time.Millisecond)
				}
				response.Results = append(response.Results, result)
			}
			mu.Unlock()
			writeJSON(w, started, response)
		case wire.PathComplete:
			var request wire.SettleRequest
			if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			mu.Lock()
			if request.LockToken != fmt.Sprintf("token-%d", request.SeqNumber) || !deadlines[request.SeqNumber].After(time.Now()) {
				mu.Unlock()
				w.WriteHeader(http.StatusConflict)
				return
			}
			completed[request.SeqNumber]++
			completeCalls++
			count := completeCalls
			mu.Unlock()
			writeJSON(w, started, wire.SettleResponse{Ok: true})
			if count == messages {
				close(allComplete)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	defer close(serverStop)
	client, err := Open(ctx, server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	done := make(chan error, 1)
	go func() {
		done <- client.Receiver("q", WithConcurrency(messages), WithPrefetch(messages), WithAutoRenew(), WithErrorHandler(func(err error) {
			mu.Lock()
			observed = append(observed, err)
			mu.Unlock()
			select {
			case failed <- err:
			default:
			}
		})).Run(ctx, func(handlerCtx context.Context, message *Message) error {
			mu.Lock()
			handlerCalls++
			handled[message.SequenceNumber]++
			mu.Unlock()
			if message.MessageID != fmt.Sprintf("message-%d", message.SequenceNumber) || string(message.Body) != fmt.Sprintf("payload-%d", message.SequenceNumber) || message.DeliveryCount != 1 {
				return errors.New("delivery identity differs")
			}
			if !wait(handlerCtx, 20*time.Millisecond) {
				return handlerCtx.Err()
			}
			return nil
		})
	}()
	select {
	case <-allComplete:
	case <-failed:
	case <-ctx.Done():
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v, want caller cancellation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Receiver did not join")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(observed) != 0 || handlerCalls != messages || completeCalls != messages {
		t.Fatalf("valid shared-budget batch failed: handlers=%d complete=%d errors=%v renewRequests=%d batchSizes=%v", handlerCalls, completeCalls, observed, renewalRequests, batchSizes)
	}
	for i := 1; i <= messages; i++ {
		if handled[int64(i)] != 1 || completed[int64(i)] != 1 {
			t.Fatalf("sequence %d handled/completed %d/%d", i, handled[int64(i)], completed[int64(i)])
		}
	}
	if renewalRequests != 1 || len(batchSizes) != 1 || batchSizes[0] != messages {
		t.Fatalf("initial confirmation requests=%d batchSizes=%v, want one batch of four", renewalRequests, batchSizes)
	}
}

type initialBatchSource struct {
	*deadlineLeaseSource
	batchFn  func(context.Context, []*Message) ([]initialRenewalResult, error)
	legacyFn func(context.Context, int64) error
}

func (s *initialBatchSource) renewInitialBatch(ctx context.Context, _ string, messages []*Message) ([]initialRenewalResult, error) {
	return s.batchFn(ctx, messages)
}

func (s *initialBatchSource) renew(ctx context.Context, queue string, seq int64, token string) error {
	if s.legacyFn != nil {
		return s.legacyFn(ctx, seq)
	}
	return s.fakeReceiveSource.renew(ctx, queue, seq, token)
}

func initialBatchMessages(source *initialBatchSource, count int) []*Message {
	messages := make([]*Message, count)
	for i := range messages {
		message := source.fakeReceiveSource.message(int64(i + 1))
		message.s = source
		message.LockedUntil = time.Now().Add(time.Second)
		message.localLeaseDeadline = message.LockedUntil
		message.leaseResponseRTT = time.Second
		message.leaseClockResolution = time.Millisecond
		messages[i] = message
	}
	return messages
}

func TestInitialConfirmationBatchValidatesEveryWireResult(t *testing.T) {
	for _, name := range []string{"partial", "missing", "wrong sequence", "invalid deadline"} {
		t.Run(name, func(t *testing.T) {
			var calls int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				var body wire.RenewBatchRequest
				if request.URL.Path != wire.PathRenewBatch || json.NewDecoder(request.Body).Decode(&body) != nil || len(body.Messages) != 2 {
					t.Error("initial confirmation changed its single batch request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				atomic.AddInt32(&calls, 1)
				deadline := time.Now().Add(time.Second).UnixNano() / int64(time.Millisecond)
				results := []wire.SettleItemResult{{SeqNumber: 1, Ok: true, LockedUntilMs: deadline}, {SeqNumber: 2}}
				switch name {
				case "missing":
					results = results[:1]
				case "wrong sequence":
					results[1].SeqNumber = 1
				case "invalid deadline":
					results[0].LockedUntilMs = 0
				}
				w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(time.Now().UnixNano()/int64(time.Millisecond), 10))
				_ = json.NewEncoder(w).Encode(wire.RenewBatchResponse{Results: results})
			}))
			defer server.Close()
			client, err := Open(context.Background(), server.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			messages := []*Message{client.Message("q", 1, "one"), client.Message("q", 2, "two")}
			results, err := client.renewInitialBatch(context.Background(), "q", messages)
			if atomic.LoadInt32(&calls) != 1 {
				t.Fatal("initial confirmation was not one request")
			}
			if name != "partial" {
				if !errors.Is(err, ErrOutcomeUnknown) || results != nil {
					t.Fatalf("malformed confirmation accepted: results=%v err=%v", results, err)
				}
				return
			}
			if err != nil || len(results) != 2 || results[0].err != nil || !results[0].lease.deadline.After(time.Now()) || !errors.Is(results[1].err, ErrLockLost) {
				t.Fatalf("partial ownership was not fenced per item: results=%v err=%v", results, err)
			}
			if !messages[0].LockedUntil.IsZero() || !messages[1].LockedUntil.IsZero() {
				t.Fatal("initial confirmation mutated the public message deadline")
			}
		})
	}
}

func TestInitialConfirmationBatchFailureStopsBeforeDispatch(t *testing.T) {
	for _, status := range []int{401, 403, 503} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			base := &fakeReceiveSource{}
			source := &initialBatchSource{deadlineLeaseSource: &deadlineLeaseSource{fakeReceiveSource: base}}
			messages := initialBatchMessages(source, 2)
			var runCtx context.Context
			var batchCalls, handlers, callbacks int32
			base.receiveFn = func(call context.Context, n int, _ receiveRecord) ([]*Message, error) {
				if n == 1 {
					runCtx = call
					return messages, nil
				}
				<-call.Done()
				return nil, call.Err()
			}
			responseErr := &HTTPError{StatusCode: status, cause: ErrPermissionDenied}
			source.batchFn = func(context.Context, []*Message) ([]initialRenewalResult, error) {
				atomic.AddInt32(&batchCalls, 1)
				return nil, responseErr
			}
			r := newReceiver(source, "q", []ReceiverOption{WithAutoRenew(), WithConcurrency(2), WithErrorHandler(func(error) {
				atomic.AddInt32(&callbacks, 1)
				if status != 503 && runCtx.Err() == nil {
					t.Error("permanent batch error notified before stopping Run")
				}
				if status == 503 && runCtx.Err() != nil && ctx.Err() == nil {
					t.Error("503 permission body became a permanent Run failure")
				}
				cancel()
			})})
			err := r.Run(ctx, func(context.Context, *Message) error { atomic.AddInt32(&handlers, 1); return nil })
			if atomic.LoadInt32(&handlers) != 0 || atomic.LoadInt32(&batchCalls) != 1 || atomic.LoadInt32(&callbacks) == 0 || len(base.settleSnapshot()) != 0 {
				t.Fatal("failed batch reached a handler, settlement or another batch probe")
			}
			if status != 503 && (err != responseErr || len(base.receiveSnapshot()) != 1) {
				t.Fatalf("permanent batch error did not fence Run: %v", err)
			}
			if status == 503 && !errors.Is(err, context.Canceled) {
				t.Fatalf("503 no longer follows per-item fail-closed semantics: %v", err)
			}
		})
	}
}

func TestInitialConfirmationLegacyOrderReleasesBeforeHandlers(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &initialBatchSource{deadlineLeaseSource: &deadlineLeaseSource{fakeReceiveSource: base}}
	messages := initialBatchMessages(source, 3)
	now := time.Now()
	messages[0].localLeaseDeadline = now.Add(900 * time.Millisecond)
	messages[1].localLeaseDeadline = now.Add(500 * time.Millisecond)
	messages[2].localLeaseDeadline = now.Add(700 * time.Millisecond)
	var probes int32
	source.batchFn = func(context.Context, []*Message) ([]initialRenewalResult, error) {
		atomic.AddInt32(&probes, 1)
		return nil, ErrUnsupported
	}
	var mu sync.Mutex
	var order []int64
	allRenewed := make(chan struct{})
	source.legacyFn = func(_ context.Context, seq int64) error {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, seq)
		if len(order) == 3 {
			close(allRenewed)
		}
		return nil
	}
	r := newReceiver(source, "q", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	plans, err := r.prepareInitialRenewals(ctx, messages, true)
	if err != nil {
		t.Fatal(err)
	}
	releaseHandlers := make(chan struct{})
	var workers sync.WaitGroup
	for i, message := range messages {
		workers.Add(1)
		go func(message *Message, plan *initialRenewalPlan) {
			defer workers.Done()
			r.processWithHandlerRelease(ctx, message, func(context.Context, *Message) error { <-releaseHandlers; return nil }, func() {}, func(error) {}, true, plan)
		}(message, plans[i])
	}
	select {
	case <-allRenewed:
	case <-ctx.Done():
		close(releaseHandlers)
		workers.Wait()
		t.Fatal("a handler held the next initial confirmation")
	}
	close(releaseHandlers)
	workers.Wait()
	mu.Lock()
	got := append([]int64(nil), order...)
	mu.Unlock()
	if len(got) != 3 || got[0] != 2 || got[1] != 3 || got[2] != 1 || len(base.settleSnapshot()) != 3 {
		t.Fatalf("legacy confirmation order=%v", got)
	}
	_, err = r.prepareInitialRenewals(ctx, messages, true)
	if err != nil || atomic.LoadInt32(&probes) != 1 {
		t.Fatal("unsupported initial batch capability was not cached")
	}
}

func TestInitialConfirmationUnsupportedProbeCannotResetWatchdog(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &initialBatchSource{deadlineLeaseSource: &deadlineLeaseSource{fakeReceiveSource: base}}
	messages := initialBatchMessages(source, 2)
	for _, message := range messages {
		message.localLeaseDeadline = time.Now().Add(80 * time.Millisecond)
	}
	source.batchFn = func(ctx context.Context, _ []*Message) ([]initialRenewalResult, error) {
		<-ctx.Done()
		return nil, ErrUnsupported
	}
	var legacy, handlers, errorsSeen int32
	source.legacyFn = func(context.Context, int64) error { atomic.AddInt32(&legacy, 1); return nil }
	r := newReceiver(source, "q", []ReceiverOption{WithErrorHandler(func(error) { atomic.AddInt32(&errorsSeen, 1) })})
	plans, err := r.prepareInitialRenewals(context.Background(), messages, true)
	if err != nil {
		t.Fatal(err)
	}
	r.processWithHandlerRelease(context.Background(), messages[0], func(context.Context, *Message) error { atomic.AddInt32(&handlers, 1); return nil }, func() {}, func(error) {}, true, plans[0])
	if atomic.LoadInt32(&legacy) != 0 || atomic.LoadInt32(&handlers) != 0 || atomic.LoadInt32(&errorsSeen) != 1 {
		t.Fatal("404 retry widened an exhausted original watchdog")
	}
}

func TestInitialConfirmationLateAckAndPartialResults(t *testing.T) {
	for _, kind := range []string{"partial", "malformed", "late acknowledgement", "expired acknowledgement", "goexit"} {
		t.Run(kind, func(t *testing.T) {
			base := &fakeReceiveSource{}
			source := &initialBatchSource{deadlineLeaseSource: &deadlineLeaseSource{fakeReceiveSource: base}}
			messages := initialBatchMessages(source, 2)
			if kind == "late acknowledgement" {
				for _, message := range messages {
					message.localLeaseDeadline = time.Now().Add(80 * time.Millisecond)
				}
			}
			source.batchFn = func(ctx context.Context, messages []*Message) ([]initialRenewalResult, error) {
				if kind == "goexit" {
					runtime.Goexit()
				}
				if kind == "late acknowledgement" {
					<-ctx.Done()
				}
				deadline := time.Now().Add(time.Second)
				if kind == "expired acknowledgement" {
					deadline = time.Now().Add(-time.Millisecond)
				}
				results := make([]initialRenewalResult, len(messages))
				for i := range results {
					results[i].lease = renewalLease{deadline: deadline, clockResolution: time.Millisecond}
				}
				if kind == "partial" {
					results[1].err = ErrLockLost
				}
				if kind == "malformed" {
					results = results[:1]
				}
				return results, nil
			}
			var handlers, errorsSeen int32
			r := newReceiver(source, "q", []ReceiverOption{WithErrorHandler(func(error) { atomic.AddInt32(&errorsSeen, 1) })})
			done := make(chan struct{})
			go func() {
				defer close(done)
				plans, err := r.prepareInitialRenewals(context.Background(), messages, true)
				if err != nil {
					t.Error(err)
					return
				}
				for i, message := range messages {
					r.processWithHandlerRelease(context.Background(), message, func(context.Context, *Message) error { atomic.AddInt32(&handlers, 1); return nil }, func() {}, func(error) {}, true, plans[i])
				}
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("initial batch invocation did not join")
			}
			wantHandlers := int32(0)
			if kind == "partial" {
				wantHandlers = 1
			}
			if atomic.LoadInt32(&handlers) != wantHandlers || len(base.settleSnapshot()) != int(wantHandlers) || atomic.LoadInt32(&errorsSeen) != 2-wantHandlers {
				t.Fatalf("prepared acknowledgement escaped its fence: handlers=%d errors=%d", handlers, errorsSeen)
			}
		})
	}
}

func TestInitialConfirmationRunCancellationJoinsBatch(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &initialBatchSource{deadlineLeaseSource: &deadlineLeaseSource{fakeReceiveSource: base}}
	messages := initialBatchMessages(source, 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	base.receiveFn = func(call context.Context, n int, _ receiveRecord) ([]*Message, error) {
		if n == 1 {
			return messages, nil
		}
		<-call.Done()
		return nil, call.Err()
	}
	started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	source.batchFn = func(call context.Context, _ []*Message) ([]initialRenewalResult, error) {
		close(started)
		<-call.Done()
		close(canceled)
		<-release
		return []initialRenewalResult{{lease: renewalLease{deadline: time.Now().Add(time.Hour)}}, {lease: renewalLease{deadline: time.Now().Add(time.Hour)}}}, nil
	}
	var handlers, errorsSeen int32
	r := newReceiver(source, "q", []ReceiverOption{WithConcurrency(2), WithErrorHandler(func(error) { atomic.AddInt32(&errorsSeen, 1) })})
	// A Receive replay forces the initial fence without requiring auto-renew.
	first := true
	originalReceive := base.receiveFn
	base.receiveFn = func(call context.Context, n int, record receiveRecord) ([]*Message, error) {
		if first {
			first = false
			return nil, &HTTPError{StatusCode: 503}
		}
		return originalReceive(call, n-1, record)
	}
	done := make(chan error, 1)
	go func() {
		done <- r.Run(ctx, func(context.Context, *Message) error { atomic.AddInt32(&handlers, 1); return nil })
	}()
	<-started
	cancel()
	<-canceled
	select {
	case <-done:
		close(release)
		t.Fatal("Run detached its canceled initial batch")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not join the initial batch")
	}
	if handlers != 0 || errorsSeen != 0 || len(base.settleSnapshot()) != 0 {
		t.Fatal("late canceled batch acknowledgement dispatched work")
	}
}

func TestInitialConfirmationOversizedGroupUsesOrderedFallback(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &initialBatchSource{deadlineLeaseSource: &deadlineLeaseSource{fakeReceiveSource: base}}
	var batchCalls int32
	source.batchFn = func(context.Context, []*Message) ([]initialRenewalResult, error) {
		atomic.AddInt32(&batchCalls, 1)
		return nil, ErrInvalidArgument
	}
	messages := initialBatchMessages(source, MaxRenewBatch+1)
	r := newReceiver(source, "q", nil)
	plans, err := r.prepareInitialRenewals(context.Background(), messages, true)
	if err != nil || atomic.LoadInt32(&batchCalls) != 0 || len(plans) != len(messages) {
		t.Fatal("large custom-source receive became a rejected renewal batch")
	}
	for i, plan := range plans {
		if plan == nil || plan.result != nil || plan.done == nil || (i > 0 && plan.previous != plans[i-1].done) {
			t.Fatal("large custom-source receive lost its ordered fallback")
		}
	}
}

func TestInitialConfirmationAbnormalLegacyExitReleasesNextItem(t *testing.T) {
	for _, kind := range []string{"goexit", "panic"} {
		t.Run(kind, func(t *testing.T) {
			base := &fakeReceiveSource{}
			source := &initialBatchSource{deadlineLeaseSource: &deadlineLeaseSource{fakeReceiveSource: base}}
			messages := initialBatchMessages(source, 2)
			source.legacyFn = func(_ context.Context, seq int64) error {
				if seq == 1 {
					if kind == "goexit" {
						runtime.Goexit()
					}
					panic("synthetic initial confirmation panic")
				}
				return nil
			}
			r := newReceiver(source, "q", nil)
			r.renewBatchUnsupported = true
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			plans, err := r.prepareInitialRenewals(ctx, messages, true)
			if err != nil {
				t.Fatal(err)
			}
			var workers sync.WaitGroup
			var handlers, panics int32
			for i, message := range messages {
				workers.Add(1)
				go func(message *Message, plan *initialRenewalPlan) {
					defer workers.Done()
					defer func() {
						if recover() != nil {
							atomic.AddInt32(&panics, 1)
						}
					}()
					r.processWithHandlerRelease(ctx, message, func(context.Context, *Message) error { atomic.AddInt32(&handlers, 1); return nil }, func() {}, func(error) {}, true, plan)
				}(message, plans[i])
			}
			joined := make(chan struct{})
			go func() { workers.Wait(); close(joined) }()
			select {
			case <-joined:
			case <-ctx.Done():
				t.Fatal("abnormal initial confirmation stranded its successor")
			}
			if handlers != 1 || len(base.settleSnapshot()) != 1 || (kind == "panic" && panics != 1) {
				t.Fatal("abnormal initial confirmation changed handler or cleanup behavior")
			}
		})
	}
}

func TestInitialConfirmationDuplicateSelectedMessagesAreRejected(t *testing.T) {
	for _, kind := range []string{"same pointer", "same positive sequence", "same zero-sequence pointer"} {
		t.Run(kind, func(t *testing.T) {
			base := &fakeReceiveSource{}
			source := &initialBatchSource{deadlineLeaseSource: &deadlineLeaseSource{fakeReceiveSource: base}}
			messages := initialBatchMessages(source, 2)
			switch kind {
			case "same pointer":
				messages[1] = messages[0]
			case "same positive sequence":
				messages[1].SequenceNumber = messages[0].SequenceNumber
			case "same zero-sequence pointer":
				messages[0].SequenceNumber = 0
				messages[1] = messages[0]
			}
			var calls, handlers, callbacks int32
			var runCtx context.Context
			source.batchFn = func(context.Context, []*Message) ([]initialRenewalResult, error) {
				atomic.AddInt32(&calls, 1)
				return nil, nil
			}
			base.receiveFn = func(ctx context.Context, _ int, _ receiveRecord) ([]*Message, error) {
				runCtx = ctx
				return messages, nil
			}
			r := newReceiver(source, "q", []ReceiverOption{WithConcurrency(2), WithAutoRenew(), WithErrorHandler(func(error) {
				atomic.AddInt32(&callbacks, 1)
				if runCtx.Err() == nil {
					t.Error("malformed selected batch did not stop Run before notification")
				}
			})})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err := r.Run(ctx, func(context.Context, *Message) error { atomic.AddInt32(&handlers, 1); return nil })
			if !errors.Is(err, ErrInvalidArgument) || calls != 0 || handlers != 0 || callbacks != 1 || len(base.receiveSnapshot()) != 1 || len(base.settleSnapshot()) != 0 {
				t.Fatal("malformed selected batch reached renewal, handler or settlement")
			}
		})
	}
}

func TestInitialConfirmationPerItemStatusRespectsRunBoundary(t *testing.T) {
	for _, status := range []int{403, 503} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			base := &fakeReceiveSource{}
			source := &initialBatchSource{deadlineLeaseSource: &deadlineLeaseSource{fakeReceiveSource: base}}
			messages := initialBatchMessages(source, 2)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			var runCtx context.Context
			base.receiveFn = func(call context.Context, n int, _ receiveRecord) ([]*Message, error) {
				if n == 1 {
					runCtx = call
					return messages, nil
				}
				<-call.Done()
				return nil, call.Err()
			}
			responseErr := &HTTPError{StatusCode: status, cause: ErrPermissionDenied}
			source.batchFn = func(context.Context, []*Message) ([]initialRenewalResult, error) {
				return []initialRenewalResult{
					{lease: renewalLease{deadline: time.Now().Add(time.Second), clockResolution: time.Millisecond}},
					{err: responseErr},
				}, nil
			}
			var handlers, invalidHandlers, callbacks int32
			r := newReceiver(source, "q", []ReceiverOption{WithConcurrency(2), WithAutoRenew(), WithErrorHandler(func(error) {
				atomic.AddInt32(&callbacks, 1)
				if status == 403 && runCtx.Err() == nil {
					t.Error("per-item permanent error was notified before stopping Run")
				}
				if status == 503 && ctx.Err() == nil && runCtx.Err() != nil {
					t.Error("per-item 503 permission body became permanent")
				}
				cancel()
			})})
			err := r.Run(ctx, func(_ context.Context, message *Message) error {
				atomic.AddInt32(&handlers, 1)
				if message.SequenceNumber == 2 {
					atomic.AddInt32(&invalidHandlers, 1)
				}
				return nil
			})
			if callbacks == 0 || invalidHandlers != 0 {
				t.Fatal("unconfirmed per-item result was dispatched or silently dropped")
			}
			if status == 403 && (err != responseErr || handlers != 0 || len(base.settleSnapshot()) != 0 || len(base.receiveSnapshot()) != 1) {
				t.Fatal("per-item permanent error did not fence the whole dispatch")
			}
			if status == 503 && !errors.Is(err, context.Canceled) {
				t.Fatalf("per-item transient error stopped Run permanently: %v", err)
			}
		})
	}
}

func TestInitialConfirmationLateUnsupportedFailsWindowWithoutStoppingRun(t *testing.T) {
	base := &fakeReceiveSource{}
	source := &initialBatchSource{deadlineLeaseSource: &deadlineLeaseSource{fakeReceiveSource: base}}
	messages := initialBatchMessages(source, 2)
	deadline := time.Now().Add(80 * time.Millisecond)
	for _, message := range messages {
		message.localLeaseDeadline = deadline
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var runCtx context.Context
	base.receiveFn = func(call context.Context, n int, _ receiveRecord) ([]*Message, error) {
		if n == 1 {
			runCtx = call
			return messages, nil
		}
		<-call.Done()
		return nil, call.Err()
	}
	source.batchFn = func(call context.Context, _ []*Message) ([]initialRenewalResult, error) {
		<-call.Done()
		return nil, &HTTPError{StatusCode: 404, cause: ErrUnsupported}
	}
	var legacy, handlers, callbacks int32
	source.legacyFn = func(context.Context, int64) error { atomic.AddInt32(&legacy, 1); return nil }
	r := newReceiver(source, "q", []ReceiverOption{WithConcurrency(2), WithAutoRenew(), WithErrorHandler(func(err error) {
		atomic.AddInt32(&callbacks, 1)
		if !errors.Is(err, ErrLockLost) || (ctx.Err() == nil && runCtx.Err() != nil) {
			t.Error("late unsupported probe replaced lease expiry with a fatal capability error")
		}
		cancel()
	})})
	err := r.Run(ctx, func(context.Context, *Message) error { atomic.AddInt32(&handlers, 1); return nil })
	if !errors.Is(err, context.Canceled) || legacy != 0 || handlers != 0 || callbacks == 0 || len(base.settleSnapshot()) != 0 {
		t.Fatal("late unsupported probe acquired a fresh watchdog or dispatched work")
	}
}

func TestInitialConfirmationCallerCancellationPreservesCanceled(t *testing.T) {
	for _, status := range []int{404, 403} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			base := &fakeReceiveSource{}
			source := &initialBatchSource{deadlineLeaseSource: &deadlineLeaseSource{fakeReceiveSource: base}}
			messages := initialBatchMessages(source, 2)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			base.receiveFn = func(call context.Context, n int, _ receiveRecord) ([]*Message, error) {
				if n == 1 {
					return messages, nil
				}
				<-call.Done()
				return nil, call.Err()
			}
			started := make(chan struct{})
			source.batchFn = func(call context.Context, _ []*Message) ([]initialRenewalResult, error) {
				close(started)
				<-call.Done()
				cause := ErrPermissionDenied
				if status == 404 {
					cause = ErrUnsupported
				}
				return nil, &HTTPError{StatusCode: status, cause: cause}
			}
			var handlers, callbacks int32
			r := newReceiver(source, "q", []ReceiverOption{WithConcurrency(2), WithAutoRenew(), WithErrorHandler(func(error) { atomic.AddInt32(&callbacks, 1) })})
			done := make(chan error, 1)
			go func() {
				done <- r.Run(ctx, func(context.Context, *Message) error { atomic.AddInt32(&handlers, 1); return nil })
			}()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("initial batch did not start")
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("late HTTP %d replaced caller cancellation: %v", status, err)
				}
			case <-time.After(time.Second):
				t.Fatal("canceled initial batch did not join")
			}
			if handlers != 0 || callbacks != 0 || len(base.settleSnapshot()) != 0 {
				t.Fatal("canceled initial batch dispatched or reported a stale response")
			}
		})
	}
}

// TestReceiverIsolatesExpiredAndShortLeaseMembersInBatch verifies that:
//   - With AutoRenew OFF, messages provably expired at broker timestamp are not
//     dispatched, while still-valid siblings dispatch normally.
//   - With AutoRenew ON, neither an expired sibling nor a sibling whose own
//     initial-renewal watchdog expires before RenewBatch returns cancels or
//     poisons still-valid siblings in the same batch; expired/late items still
//     fail closed individually.
//   - Without broker clock headers (untrusted clock), broker confirmation still
//     authorizes dispatch across client/broker clock skew.
func TestReceiverIsolatesExpiredAndShortLeaseMembersInBatch(t *testing.T) {
	t.Run("autorenew_off_drops_expired_only", func(t *testing.T) {
		var receiveCount int32
		var completeCount int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			nowMs := time.Now().UnixNano() / int64(time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs, 10))
			w.Header().Set(wire.ServerElapsedHeader, "1")
			switch r.URL.Path {
			case wire.PathReceive:
				if atomic.AddInt32(&receiveCount, 1) > 1 {
					_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{})
					return
				}
				_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{
					Messages: []wire.Message{
						{SeqNumber: 1, LockToken: "t1", DeliveryCount: 1, EnqueuedAtMs: nowMs - 4000, LockedUntilMs: nowMs - 500, Body: []byte("expired-1")},
						{SeqNumber: 2, LockToken: "t2", DeliveryCount: 1, EnqueuedAtMs: nowMs - 4000, LockedUntilMs: nowMs - 100, Body: []byte("expired-2")},
						{SeqNumber: 3, LockToken: "t3", DeliveryCount: 1, EnqueuedAtMs: nowMs - 500, LockedUntilMs: nowMs + 3000, Body: []byte("valid-3")},
						{SeqNumber: 4, LockToken: "t4", DeliveryCount: 1, EnqueuedAtMs: nowMs - 500, LockedUntilMs: nowMs + 3000, Body: []byte("valid-4")},
					},
				})
			case wire.PathComplete:
				atomic.AddInt32(&completeCount, 1)
				_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		cli, err := Open(ctx, srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		var mu sync.Mutex
		handled := map[int64]int{}
		var lockLostErrs int
		rec := cli.Receiver("q", WithConcurrency(4), WithPrefetch(4), WithErrorHandler(func(err error) {
			if errors.Is(err, ErrLockLost) {
				mu.Lock()
				lockLostErrs++
				mu.Unlock()
			}
		}))

		err = rec.Run(ctx, func(_ context.Context, m *Message) error {
			mu.Lock()
			handled[m.SequenceNumber]++
			done := len(handled) == 2
			mu.Unlock()
			if done {
				go func() {
					deadline := time.Now().Add(2 * time.Second)
					for atomic.LoadInt32(&completeCount) < 2 && time.Now().Before(deadline) {
						time.Sleep(5 * time.Millisecond)
					}
					cancel()
				}()
			}
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		if handled[1] != 0 || handled[2] != 0 {
			t.Fatalf("expired messages were dispatched to handler: handled=%v", handled)
		}
		if handled[3] != 1 || handled[4] != 1 {
			t.Fatalf("valid siblings were not dispatched once each: handled=%v", handled)
		}
		if lockLostErrs < 2 {
			t.Fatalf("lockLostErrs=%d, want >= 2 notifications for expired messages", lockLostErrs)
		}
	})

	t.Run("autorenew_on_short_member_does_not_poison_valid_siblings", func(t *testing.T) {
		var receiveCount int32
		var renewBatchCalls int32
		var renewBatchSeqs []int64
		var renewMu sync.Mutex
		var completeCount int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case wire.PathReceive:
				if atomic.AddInt32(&receiveCount, 1) > 1 {
					nowMs := time.Now().UnixNano() / int64(time.Millisecond)
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs, 10))
					w.Header().Set(wire.ServerElapsedHeader, "1")
					_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{})
					return
				}
				time.Sleep(400 * time.Millisecond)
				nowMs := time.Now().UnixNano() / int64(time.Millisecond)
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs, 10))
				w.Header().Set(wire.ServerElapsedHeader, "395")
				_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{
					Messages: []wire.Message{
						{SeqNumber: 1, LockToken: "t1", DeliveryCount: 1, EnqueuedAtMs: nowMs - 4000, LockedUntilMs: nowMs - 500, Body: []byte("m1")},
						{SeqNumber: 2, LockToken: "t2", DeliveryCount: 1, EnqueuedAtMs: nowMs - 3000, LockedUntilMs: nowMs + 45, Body: []byte("m2")},
						{SeqNumber: 3, LockToken: "t3", DeliveryCount: 1, EnqueuedAtMs: nowMs - 800, LockedUntilMs: nowMs + 650, Body: []byte("m3")},
						{SeqNumber: 4, LockToken: "t4", DeliveryCount: 1, EnqueuedAtMs: nowMs - 800, LockedUntilMs: nowMs + 650, Body: []byte("m4")},
					},
				})
			case wire.PathRenewBatch:
				atomic.AddInt32(&renewBatchCalls, 1)
				var req wire.RenewBatchRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				renewMu.Lock()
				for _, item := range req.Messages {
					renewBatchSeqs = append(renewBatchSeqs, item.SeqNumber)
				}
				renewMu.Unlock()
				select {
				case <-time.After(140 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
				nowMs := time.Now().UnixNano() / int64(time.Millisecond)
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs, 10))
				w.Header().Set(wire.ServerElapsedHeader, "135")
				resp := wire.RenewBatchResponse{Results: make([]wire.SettleItemResult, len(req.Messages))}
				for i, item := range req.Messages {
					resp.Results[i] = wire.SettleItemResult{
						SeqNumber:     item.SeqNumber,
						Ok:            true,
						LockedUntilMs: nowMs + 5000,
					}
				}
				_ = json.NewEncoder(w).Encode(resp)
			case wire.PathComplete:
				nowMs := time.Now().UnixNano() / int64(time.Millisecond)
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs, 10))
				atomic.AddInt32(&completeCount, 1)
				_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		cli, err := Open(ctx, srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		var mu sync.Mutex
		handled := map[int64]int{}
		var lockLostErrs int
		rec := cli.Receiver("q", WithConcurrency(4), WithPrefetch(4), WithAutoRenew(), WithErrorHandler(func(err error) {
			if errors.Is(err, ErrLockLost) {
				mu.Lock()
				lockLostErrs++
				mu.Unlock()
			}
		}))

		err = rec.Run(ctx, func(_ context.Context, m *Message) error {
			mu.Lock()
			handled[m.SequenceNumber]++
			gotValid := handled[3] > 0 && handled[4] > 0
			mu.Unlock()
			if gotValid {
				go func() {
					deadline := time.Now().Add(2 * time.Second)
					for atomic.LoadInt32(&completeCount) < 2 && time.Now().Before(deadline) {
						time.Sleep(5 * time.Millisecond)
					}
					cancel()
				}()
			}
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		if handled[1] != 0 || handled[2] != 0 {
			t.Fatalf("expired or past-watchdog messages were dispatched: handled=%v", handled)
		}
		if handled[3] != 1 || handled[4] != 1 {
			t.Fatalf("healthy siblings were poisoned by expired/short batch members: handled=%v renewBatchCalls=%d seqs=%v",
				handled, atomic.LoadInt32(&renewBatchCalls), renewBatchSeqs)
		}
		renewMu.Lock()
		for _, seq := range renewBatchSeqs {
			if seq == 1 {
				t.Fatalf("definitely-expired seq=1 should not have been sent in RenewBatch: %v", renewBatchSeqs)
			}
		}
		renewMu.Unlock()
		if lockLostErrs < 2 {
			t.Fatalf("lockLostErrs=%d, want >= 2 (seq 1 expired + seq 2 watchdog)", lockLostErrs)
		}
	})

	t.Run("untrusted_clock_preserves_broker_confirmation", func(t *testing.T) {
		var receiveCount int32
		var completeCount int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header()["Date"] = nil
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case wire.PathReceive:
				if atomic.AddInt32(&receiveCount, 1) > 1 {
					_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{})
					return
				}
				_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{
					Messages: []wire.Message{
						{SeqNumber: 10, LockToken: "tok10", DeliveryCount: 1, EnqueuedAtMs: time.Now().Add(-6*time.Second).UnixNano() / int64(time.Millisecond), LockedUntilMs: time.Now().Add(-2*time.Second).UnixNano() / int64(time.Millisecond), Body: []byte("skewed")},
					},
				})
			case wire.PathRenewBatch:
				_ = json.NewEncoder(w).Encode(wire.RenewBatchResponse{
					Results: []wire.SettleItemResult{{SeqNumber: 10, Ok: true, LockedUntilMs: time.Now().Add(-1*time.Second).UnixNano() / int64(time.Millisecond)}},
				})
			case wire.PathComplete:
				atomic.AddInt32(&completeCount, 1)
				_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		cli, err := Open(ctx, srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		var handled int32
		rec := cli.Receiver("q", WithConcurrency(1), WithAutoRenew())
		err = rec.Run(ctx, func(_ context.Context, m *Message) error {
			atomic.AddInt32(&handled, 1)
			go func() {
				deadline := time.Now().Add(2 * time.Second)
				for atomic.LoadInt32(&completeCount) < 1 && time.Now().Before(deadline) {
					time.Sleep(5 * time.Millisecond)
				}
				cancel()
			}()
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		if atomic.LoadInt32(&handled) != 1 {
			t.Fatalf("untrusted-clock message was falsely dropped: handled=%d", atomic.LoadInt32(&handled))
		}
	})

	t.Run("attempt_id_replay_preserves_attempt_and_isolates_expired", func(t *testing.T) {
		var receiveCount int32
		var firstAttemptID, secondAttemptID string
		var attemptMu sync.Mutex
		var renewSeqs []int64
		var renewMu sync.Mutex
		var completeCount int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			nowMs := time.Now().UnixNano() / int64(time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs, 10))
			w.Header().Set(wire.ServerElapsedHeader, "1")
			switch r.URL.Path {
			case wire.PathReceive:
				var req wire.ReceiveRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				n := atomic.AddInt32(&receiveCount, 1)
				attemptMu.Lock()
				if n == 1 {
					firstAttemptID = req.AttemptID
				} else if n == 2 {
					secondAttemptID = req.AttemptID
				}
				attemptMu.Unlock()
				if n == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					_ = json.NewEncoder(w).Encode(wire.ErrorBody{Code: "unavailable", Message: "transient"})
					return
				}
				if n > 2 {
					_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{})
					return
				}
				_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{
					Messages: []wire.Message{
						{SeqNumber: 21, LockToken: "t21", DeliveryCount: 1, EnqueuedAtMs: nowMs - 4000, LockedUntilMs: nowMs - 300, Body: []byte("m21")},
						{SeqNumber: 22, LockToken: "t22", DeliveryCount: 1, EnqueuedAtMs: nowMs - 3000, LockedUntilMs: nowMs + 45, Body: []byte("m22")},
						{SeqNumber: 23, LockToken: "t23", DeliveryCount: 1, EnqueuedAtMs: nowMs - 500, LockedUntilMs: nowMs + 2000, Body: []byte("m23")},
						{SeqNumber: 24, LockToken: "t24", DeliveryCount: 1, EnqueuedAtMs: nowMs - 500, LockedUntilMs: nowMs + 2000, Body: []byte("m24")},
					},
				})
			case wire.PathRenewBatch:
				var req wire.RenewBatchRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				renewMu.Lock()
				for _, item := range req.Messages {
					renewSeqs = append(renewSeqs, item.SeqNumber)
				}
				renewMu.Unlock()
				select {
				case <-time.After(140 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
				nowMs2 := time.Now().UnixNano() / int64(time.Millisecond)
				w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs2, 10))
				w.Header().Set(wire.ServerElapsedHeader, "135")
				resp := wire.RenewBatchResponse{Results: make([]wire.SettleItemResult, len(req.Messages))}
				for i, item := range req.Messages {
					resp.Results[i] = wire.SettleItemResult{SeqNumber: item.SeqNumber, Ok: true, LockedUntilMs: nowMs2 + 5000}
				}
				_ = json.NewEncoder(w).Encode(resp)
			case wire.PathComplete:
				atomic.AddInt32(&completeCount, 1)
				_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		cli, err := Open(ctx, srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		var mu sync.Mutex
		handled := map[int64]int{}
		rec := cli.Receiver("q", WithConcurrency(4), WithPrefetch(4))
		err = rec.Run(ctx, func(_ context.Context, m *Message) error {
			mu.Lock()
			handled[m.SequenceNumber]++
			gotValid := handled[23] > 0 && handled[24] > 0
			mu.Unlock()
			if gotValid {
				go func() {
					deadline := time.Now().Add(2 * time.Second)
					for atomic.LoadInt32(&completeCount) < 2 && time.Now().Before(deadline) {
						time.Sleep(5 * time.Millisecond)
					}
					cancel()
				}()
			}
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		attemptMu.Lock()
		a1, a2 := firstAttemptID, secondAttemptID
		attemptMu.Unlock()
		if a1 == "" || a1 != a2 {
			t.Fatalf("AttemptID not preserved across retry: first=%q second=%q", a1, a2)
		}
		if handled[21] != 0 || handled[22] != 0 {
			t.Fatalf("expired/past-watchdog replay items dispatched: handled=%v", handled)
		}
		if handled[23] != 1 || handled[24] != 1 {
			t.Fatalf("healthy replay siblings not dispatched: handled=%v", handled)
		}
		renewMu.Lock()
		for _, seq := range renewSeqs {
			if seq == 21 {
				t.Fatalf("definitely-expired replay seq=21 should not be sent in RenewBatch: %v", renewSeqs)
			}
		}
		renewMu.Unlock()
	})
}
