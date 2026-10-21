package ledger

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

const (
	SchemaVersion = 1
	MaxBatches    = 4096
	MaxStateBytes = 4 << 20
)

var (
	datePattern = regexp.MustCompile(`^[0-9]{8}$`)
	namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
)

// Receipt is an authenticated writer's statement about one contiguous batch
// and the delivery result reported for each configured target. PayloadSHA256
// commits to the writer-supplied batch bytes; the ledger cannot independently
// prove that those bytes contain the original events.
type Receipt struct {
	PartitionDate string          `json:"partition_date"`
	BatchID       string          `json:"batch_id"`
	FirstSequence uint64          `json:"first_sequence"`
	LastSequence  uint64          `json:"last_sequence"`
	PayloadSHA256 string          `json:"payload_sha256"`
	Deliveries    map[string]bool `json:"deliveries"`
	LateTargets   map[string]bool `json:"late_targets,omitempty"`
}

// Seal declares a trusted writer's expected sequence boundary for one
// partition and delivery target. A proof remains unverified until this seal
// exists and every sequence in the range is covered by successful receipts.
type Seal struct {
	PartitionDate string `json:"partition_date"`
	Target        string `json:"target"`
	FirstSequence uint64 `json:"first_sequence"`
	LastSequence  uint64 `json:"last_sequence"`
	SealedBy      string `json:"sealed_by"`
}

type partitionState struct {
	SchemaVersion int                `json:"schema_version"`
	PartitionDate string             `json:"partition_date"`
	Receipts      map[string]Receipt `json:"receipts"`
	Seals         map[string]Seal    `json:"seals"`
}

// Proof matches the existing archive-side ledger proof contract.
type Proof struct {
	SchemaVersion  int    `json:"schema_version"`
	PartitionDate  string `json:"partition_date"`
	SourceInstance string `json:"source_instance"`
	LedgerRef      string `json:"ledger_ref"`
	Verified       bool   `json:"verified"`
	LateDataRef    string `json:"late_data_ref,omitempty"`
}

func newState(date string) partitionState {
	return partitionState{SchemaVersion: SchemaVersion, PartitionDate: date,
		Receipts: map[string]Receipt{}, Seals: map[string]Seal{}}
}

func validateDate(date string) error {
	if !datePattern.MatchString(date) {
		return errors.New("partition_date must be YYYYMMDD")
	}
	parsed, err := time.Parse("20060102", date)
	if err != nil || parsed.Format("20060102") != date {
		return errors.New("partition_date must be a valid calendar date")
	}
	return nil
}

func validateName(value, field string) error {
	if !namePattern.MatchString(value) {
		return fmt.Errorf("%s has invalid format", field)
	}
	return nil
}

func validateReceipt(r Receipt) error {
	if err := validateDate(r.PartitionDate); err != nil {
		return err
	}
	if err := validateName(r.BatchID, "batch_id"); err != nil {
		return err
	}
	if r.FirstSequence == 0 || r.LastSequence < r.FirstSequence || r.LastSequence == ^uint64(0) {
		return errors.New("receipt sequence range is invalid")
	}
	digest, err := hex.DecodeString(r.PayloadSHA256)
	if err != nil || len(digest) != sha256.Size || strings.ToLower(r.PayloadSHA256) != r.PayloadSHA256 {
		return errors.New("payload_sha256 must be 64 lowercase hexadecimal characters")
	}
	if len(r.Deliveries) == 0 {
		return errors.New("deliveries must include at least one target")
	}
	for target := range r.Deliveries {
		if err := validateName(target, "delivery target"); err != nil {
			return err
		}
	}
	return nil
}

func validateSeal(s Seal) error {
	if err := validateDate(s.PartitionDate); err != nil {
		return err
	}
	if err := validateName(s.Target, "target"); err != nil {
		return err
	}
	if err := validateName(s.SealedBy, "sealed_by"); err != nil {
		return err
	}
	if s.FirstSequence == 0 || s.LastSequence < s.FirstSequence || s.LastSequence == ^uint64(0) {
		return errors.New("seal sequence range is invalid")
	}
	return nil
}

func validateState(s partitionState, date string) error {
	if s.SchemaVersion != SchemaVersion || s.PartitionDate != date || s.Receipts == nil || s.Seals == nil {
		return errors.New("invalid ledger state")
	}
	if len(s.Receipts) > MaxBatches {
		return errors.New("ledger batch limit exceeded")
	}
	receipts := make([]Receipt, 0, len(s.Receipts))
	for id, receipt := range s.Receipts {
		if id != receipt.BatchID || receipt.PartitionDate != date {
			return errors.New("ledger receipt identity mismatch")
		}
		if err := validateReceipt(receipt); err != nil {
			return err
		}
		for target, late := range receipt.LateTargets {
			if !late || validateName(target, "late target") != nil {
				return errors.New("invalid late receipt target")
			}
			if _, ok := s.Seals[target]; !ok {
				return errors.New("late receipt target has no seal")
			}
		}
		receipts = append(receipts, receipt)
	}
	for target, seal := range s.Seals {
		if target != seal.Target || seal.PartitionDate != date {
			return errors.New("ledger seal identity mismatch")
		}
		if err := validateSeal(seal); err != nil {
			return err
		}
	}
	sort.Slice(receipts, func(i, j int) bool { return receipts[i].FirstSequence < receipts[j].FirstSequence })
	for i := 1; i < len(receipts); i++ {
		if receipts[i].FirstSequence <= receipts[i-1].LastSequence {
			return errors.New("ledger receipts contain overlapping sequence ranges")
		}
	}
	return nil
}

func proofFor(state partitionState, target, ref string) Proof {
	p := Proof{SchemaVersion: SchemaVersion, PartitionDate: state.PartitionDate, SourceInstance: target, LedgerRef: ref}
	seal, ok := state.Seals[target]
	if !ok {
		return p
	}

	receipts := make([]Receipt, 0, len(state.Receipts))
	uncoveredLate := false
	for _, receipt := range state.Receipts {
		if receipt.LateTargets[target] {
			p.LateDataRef = "late"
		}
		if receipt.LastSequence > seal.LastSequence {
			uncoveredLate = true
			p.LateDataRef = "late"
		}
		if receipt.LastSequence >= seal.FirstSequence && receipt.FirstSequence <= seal.LastSequence {
			receipts = append(receipts, receipt)
		}
	}
	sort.Slice(receipts, func(i, j int) bool { return receipts[i].FirstSequence < receipts[j].FirstSequence })
	next := seal.FirstSequence
	for _, receipt := range receipts {
		if receipt.FirstSequence != next || !receipt.Deliveries[target] {
			return p
		}
		if receipt.LastSequence >= seal.LastSequence {
			next = seal.LastSequence + 1
			break
		}
		next = receipt.LastSequence + 1
	}
	p.Verified = next > seal.LastSequence && !uncoveredLate
	return p
}
