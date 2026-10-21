package ledger

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

type memoryRepository struct {
	mu       sync.Mutex
	states   map[string]partitionState
	versions map[string]uint64
}

func newMemoryRepository() *memoryRepository {
	return &memoryRepository{states: map[string]partitionState{}, versions: map[string]uint64{}}
}
func (m *memoryRepository) Reference(date string) string { return "memory://ledger/" + date }
func (m *memoryRepository) Load(_ context.Context, date string) (partitionState, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	state, ok := m.states[date]
	if !ok {
		state = newState(date)
	}
	return cloneState(state), fmt.Sprint(m.versions[date]), nil
}
func (m *memoryRepository) CompareAndSwap(_ context.Context, date, token string, state partitionState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if token != fmt.Sprint(m.versions[date]) {
		return ErrConflict
	}
	m.versions[date]++
	m.states[date] = cloneState(state)
	return nil
}
func cloneState(s partitionState) partitionState {
	c := newState(s.PartitionDate)
	for id, receipt := range s.Receipts {
		c.Receipts[id] = cloneReceipt(receipt)
	}
	for target, seal := range s.Seals {
		c.Seals[target] = seal
	}
	return c
}

func testService(t *testing.T) *Service {
	t.Helper()
	service, err := NewService(newMemoryRepository())
	if err != nil {
		t.Fatal(err)
	}
	return service
}
func receipt(id string, first, last uint64, targets ...string) Receipt {
	deliveries := map[string]bool{}
	for _, target := range targets {
		deliveries[target] = true
	}
	return Receipt{PartitionDate: "20261020", BatchID: id, FirstSequence: first, LastSequence: last,
		PayloadSHA256: strings.Repeat("a", 64), Deliveries: deliveries}
}
func seal(target string, first, last uint64) Seal {
	return Seal{PartitionDate: "20261020", Target: target, FirstSequence: first, LastSequence: last, SealedBy: "writer-a"}
}

func TestProofFailsClosedUntilSealedContiguousAndAcked(t *testing.T) {
	ctx := context.Background()
	service := testService(t)
	if err := service.RecordReceipt(ctx, receipt("b1", 1, 1, "vl-a")); err != nil {
		t.Fatal(err)
	}
	proof, err := service.GetProof(ctx, "20261020", "vl-a")
	if err != nil {
		t.Fatal(err)
	}
	if proof.Verified {
		t.Fatal("proof verified without seal")
	}
	if err := service.SealPartition(ctx, seal("vl-a", 1, 3)); err != nil {
		t.Fatal(err)
	}
	proof, _ = service.GetProof(ctx, "20261020", "vl-a")
	if proof.Verified {
		t.Fatal("proof verified with sequence gap")
	}
	if err := service.RecordReceipt(ctx, receipt("b3", 3, 3, "vl-a")); err != nil {
		t.Fatal(err)
	}
	proof, _ = service.GetProof(ctx, "20261020", "vl-a")
	if proof.Verified {
		t.Fatal("proof verified with missing sequence 2")
	}
	if err := service.RecordReceipt(ctx, receipt("b2", 2, 2, "vl-a")); err != nil {
		t.Fatal(err)
	}
	proof, _ = service.GetProof(ctx, "20261020", "vl-a")
	if !proof.Verified {
		t.Fatal("contiguous sealed receipts with successful delivery should verify")
	}
}

func TestProofFailsClosedForMissingOrFailedTargetACK(t *testing.T) {
	ctx := context.Background()
	service := testService(t)
	r := receipt("b1", 1, 1, "vl-a")
	delete(r.Deliveries, "vl-a")
	r.Deliveries["vl-b"] = true
	if err := service.RecordReceipt(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := service.SealPartition(ctx, seal("vl-a", 1, 1)); err != nil {
		t.Fatal(err)
	}
	proof, _ := service.GetProof(ctx, "20261020", "vl-a")
	if proof.Verified {
		t.Fatal("proof verified without target ACK")
	}
	positiveService := testService(t)
	if err := positiveService.RecordReceipt(ctx, receipt("b2", 1, 1, "vl-a")); err != nil {
		t.Fatal(err)
	}
	if err := positiveService.SealPartition(ctx, seal("vl-a", 1, 1)); err != nil {
		t.Fatal(err)
	}
	proof, _ = positiveService.GetProof(ctx, "20261020", "vl-a")
	if !proof.Verified {
		t.Fatal("successful target ACK should complete proof")
	}
}

func TestProofFailsClosedForNegativeDeliveryACK(t *testing.T) {
	ctx := context.Background()
	service := testService(t)
	r := receipt("b1", 1, 1, "vl-a")
	r.Deliveries["vl-a"] = false
	if err := service.RecordReceipt(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := service.SealPartition(ctx, seal("vl-a", 1, 1)); err != nil {
		t.Fatal(err)
	}
	proof, _ := service.GetProof(ctx, "20261020", "vl-a")
	if proof.Verified {
		t.Fatal("proof verified with a negative delivery ACK")
	}
}

func TestLateReceiptReturnsReferenceAndRequiresExpandedSeal(t *testing.T) {
	ctx := context.Background()
	service := testService(t)
	if err := service.SealPartition(ctx, seal("vl-a", 1, 1)); err != nil {
		t.Fatal(err)
	}
	if err := service.RecordReceipt(ctx, receipt("late-2", 2, 2, "vl-a")); err != nil {
		t.Fatal(err)
	}
	proof, _ := service.GetProof(ctx, "20261020", "vl-a")
	if proof.Verified || proof.LateDataRef == "" {
		t.Fatalf("late batch must be referenced and unverified until resealed: %+v", proof)
	}
	if err := service.RecordReceipt(ctx, receipt("b1", 1, 1, "vl-a")); err != nil {
		t.Fatal(err)
	}
	if err := service.SealPartition(ctx, seal("vl-a", 1, 2)); err != nil {
		t.Fatal(err)
	}
	proof, _ = service.GetProof(ctx, "20261020", "vl-a")
	if !proof.Verified || !strings.HasSuffix(proof.LateDataRef, "/late") {
		t.Fatalf("expanded seal must verify while retaining late ref: %+v", proof)
	}
}

func TestReceiptFillingGapInsideSealIsNotLate(t *testing.T) {
	ctx := context.Background()
	service := testService(t)
	if err := service.SealPartition(ctx, seal("vl-a", 1, 2)); err != nil {
		t.Fatal(err)
	}
	if err := service.RecordReceipt(ctx, receipt("b1", 1, 1, "vl-a")); err != nil {
		t.Fatal(err)
	}
	if err := service.RecordReceipt(ctx, receipt("b2", 2, 2, "vl-a")); err != nil {
		t.Fatal(err)
	}
	proof, err := service.GetProof(ctx, "20261020", "vl-a")
	if err != nil {
		t.Fatal(err)
	}
	if !proof.Verified || proof.LateDataRef != "" {
		t.Fatalf("in-range gap fill must complete proof without late-data marker: %+v", proof)
	}
}

func TestReceiptIdempotencyAndConflict(t *testing.T) {
	ctx := context.Background()
	service := testService(t)
	r := receipt("same", 1, 1, "vl-a")
	if err := service.RecordReceipt(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := service.RecordReceipt(ctx, r); err != nil {
		t.Fatalf("identical retry: %v", err)
	}
	r.PayloadSHA256 = strings.Repeat("b", 64)
	if err := service.RecordReceipt(ctx, r); err == nil {
		t.Fatal("conflicting batch ID accepted")
	}
}

func TestConcurrentIdempotentWrites(t *testing.T) {
	ctx := context.Background()
	service := testService(t)
	const n = 24
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- service.RecordReceipt(ctx, receipt(fmt.Sprintf("b-%02d", i), uint64(i+1), uint64(i+1), "vl-a"))
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := service.SealPartition(ctx, seal("vl-a", 1, n)); err != nil {
		t.Fatal(err)
	}
	proof, err := service.GetProof(ctx, "20261020", "vl-a")
	if err != nil {
		t.Fatal(err)
	}
	if !proof.Verified {
		t.Fatal("concurrent CAS writes lost a batch or failed verification")
	}
}

func TestHTTPAuthenticationAndProofContract(t *testing.T) {
	service := testService(t)
	readerToken, writerToken := strings.Repeat("r", 32), strings.Repeat("w", 32)
	handler, err := NewHTTPHandler(service, HTTPConfig{ReaderBearerToken: readerToken, WriterBearerToken: writerToken, WriterID: "writer-a"})
	if err != nil {
		t.Fatal(err)
	}
	unauthorized := httptest.NewRecorder()
	handler.ServeHTTP(unauthorized, httptest.NewRequest(http.MethodGet, "/v1/partitions/20261020/sources/vl-a/proof", nil))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized status = %d", unauthorized.Code)
	}
	writerRead := httptest.NewRequest(http.MethodGet, "/v1/partitions/20261020/sources/vl-a/proof", nil)
	writerRead.Header.Set("Authorization", "Bearer "+writerToken)
	writerReadResponse := httptest.NewRecorder()
	handler.ServeHTTP(writerReadResponse, writerRead)
	if writerReadResponse.Code != http.StatusUnauthorized {
		t.Fatalf("writer credential unexpectedly read proof: %d", writerReadResponse.Code)
	}
	readerWrite := httptest.NewRequest(http.MethodPost, "/v1/receipts", strings.NewReader("{}"))
	readerWrite.Header.Set("Authorization", "Bearer "+readerToken)
	readerWrite.Header.Set("Content-Type", "application/json")
	readerWriteResponse := httptest.NewRecorder()
	handler.ServeHTTP(readerWriteResponse, readerWrite)
	if readerWriteResponse.Code != http.StatusUnauthorized {
		t.Fatalf("reader credential unexpectedly wrote receipt: %d", readerWriteResponse.Code)
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/partitions/20261020/targets/vl-a/seal", strings.NewReader(`{"first_sequence":1,"last_sequence":1}`))
	request.Header.Set("Authorization", "Bearer "+writerToken)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("seal status = %d body=%s", recorder.Code, recorder.Body.String())
	}
	request = httptest.NewRequest(http.MethodGet, "/v1/partitions/20261020/sources/vl-a/proof", nil)
	request.Header.Set("Authorization", "Bearer "+readerToken)
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	var proof Proof
	if err := json.Unmarshal(recorder.Body.Bytes(), &proof); err != nil {
		t.Fatal(err)
	}
	if recorder.Code != http.StatusOK || proof.SchemaVersion != 1 || proof.PartitionDate != "20261020" || proof.SourceInstance != "vl-a" || proof.LedgerRef == "" || proof.Verified {
		t.Fatalf("unexpected proof response: status=%d proof=%+v", recorder.Code, proof)
	}
	trailingSlash := httptest.NewRequest(http.MethodGet, "/v1/partitions/20261020/sources/vl-a/proof/", nil)
	trailingSlash.Header.Set("Authorization", "Bearer "+writerToken)
	trailingSlashResponse := httptest.NewRecorder()
	handler.ServeHTTP(trailingSlashResponse, trailingSlash)
	if trailingSlashResponse.Code != http.StatusNotFound || trailingSlashResponse.Header().Get("Location") != "" {
		t.Fatalf("API redirected a non-canonical path: status=%d location=%q", trailingSlashResponse.Code, trailingSlashResponse.Header().Get("Location"))
	}
}

func TestDateRejectsImpossibleCalendarDate(t *testing.T) {
	if err := validateDate("20260230"); err == nil {
		t.Fatal("impossible partition date accepted")
	}
}

func TestReceiptSequenceOverlapRejected(t *testing.T) {
	service := testService(t)
	if err := service.RecordReceipt(context.Background(), receipt("b1", 1, 3, "vl-a")); err != nil {
		t.Fatal(err)
	}
	if err := service.RecordReceipt(context.Background(), receipt("b2", 3, 4, "vl-a")); err == nil {
		t.Fatal("overlapping sequence range accepted")
	}
}
