package ledger

import (
	"context"
	"errors"
	"fmt"
	"reflect"
)

const maxCASAttempts = 32

var ErrInvalidInput = errors.New("invalid ledger input")

type Service struct{ repository Repository }

func NewService(repository Repository) (*Service, error) {
	if repository == nil {
		return nil, errors.New("ledger repository is required")
	}
	return &Service{repository: repository}, nil
}

func (s *Service) RecordReceipt(ctx context.Context, receipt Receipt) error {
	if err := validateReceipt(receipt); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	if len(receipt.LateTargets) != 0 {
		return fmt.Errorf("%w: late_targets is ledger-managed", ErrInvalidInput)
	}
	return s.update(ctx, receipt.PartitionDate, func(state *partitionState) (bool, error) {
		if existing, ok := state.Receipts[receipt.BatchID]; ok {
			request := cloneReceipt(receipt)
			request.LateTargets = existing.LateTargets
			if reflect.DeepEqual(existing, request) {
				return false, nil
			}
			return false, fmt.Errorf("%w: batch_id already exists with different receipt", ErrInvalidInput)
		}
		for _, existing := range state.Receipts {
			if receipt.FirstSequence <= existing.LastSequence && existing.FirstSequence <= receipt.LastSequence {
				return false, fmt.Errorf("%w: receipt sequence range overlaps an existing batch", ErrInvalidInput)
			}
		}
		stored := cloneReceipt(receipt)
		stored.LateTargets = map[string]bool{}
		for target, seal := range state.Seals {
			if receipt.LastSequence > seal.LastSequence {
				stored.LateTargets[target] = true
			}
		}
		state.Receipts[receipt.BatchID] = stored
		return true, nil
	})
}

func (s *Service) SealPartition(ctx context.Context, seal Seal) error {
	if err := validateSeal(seal); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	return s.update(ctx, seal.PartitionDate, func(state *partitionState) (bool, error) {
		if previous, ok := state.Seals[seal.Target]; ok {
			if seal.FirstSequence != previous.FirstSequence || seal.LastSequence < previous.LastSequence {
				return false, fmt.Errorf("%w: seal cannot change its first sequence or move its boundary backwards", ErrInvalidInput)
			}
			if seal.LastSequence == previous.LastSequence {
				return false, nil
			}
		}
		state.Seals[seal.Target] = seal
		return true, nil
	})
}

func (s *Service) GetProof(ctx context.Context, date, target string) (Proof, error) {
	if err := validateDate(date); err != nil {
		return Proof{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	if err := validateName(target, "source_instance"); err != nil {
		return Proof{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	state, _, err := s.repository.Load(ctx, date)
	if err != nil {
		return Proof{}, err
	}
	if err := validateState(state, date); err != nil {
		return Proof{}, err
	}
	proof := proofFor(state, target, s.repository.Reference(date))
	if proof.LateDataRef != "" {
		proof.LateDataRef = fmt.Sprintf("ledger://%s/%s/late", date, target)
	}
	return proof, nil
}

func (s *Service) update(ctx context.Context, date string, mutate func(*partitionState) (bool, error)) error {
	for attempt := 0; attempt < maxCASAttempts; attempt++ {
		state, token, err := s.repository.Load(ctx, date)
		if err != nil {
			return err
		}
		if err := validateState(state, date); err != nil {
			return err
		}
		changed, err := mutate(&state)
		if err != nil || !changed {
			return err
		}
		if err := s.repository.CompareAndSwap(ctx, date, token, state); err != nil {
			if errors.Is(err, ErrConflict) {
				continue
			}
			return err
		}
		return nil
	}
	return ErrConflict
}

func cloneReceipt(receipt Receipt) Receipt {
	clone := receipt
	clone.Deliveries = make(map[string]bool, len(receipt.Deliveries))
	for target, delivered := range receipt.Deliveries {
		clone.Deliveries[target] = delivered
	}
	if receipt.LateTargets != nil {
		clone.LateTargets = make(map[string]bool, len(receipt.LateTargets))
		for target, late := range receipt.LateTargets {
			clone.LateTargets[target] = late
		}
	}
	return clone
}
