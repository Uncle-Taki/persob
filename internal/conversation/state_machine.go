package conversation

import (
	"fmt"

	"github.com/perso/perso-mind/internal/domain"
)

var validTransitions = map[domain.ConversationState][]domain.ConversationState{
	domain.ConvStateNew: {
		domain.ConvStateAwaitingApproval,
		domain.ConvStateAwaitingConsent,
		domain.ConvStateActive,
		domain.ConvStateDeclined,
		domain.ConvStateOptedOut,
		domain.ConvStatePaused,
		domain.ConvStateCancelled,
	},
	domain.ConvStateAwaitingApproval: {
		domain.ConvStateActive,
		domain.ConvStateAwaitingConsent,
		domain.ConvStateDeclined,
		domain.ConvStatePaused,
		domain.ConvStateCancelled,
	},
	domain.ConvStateAwaitingConsent: {
		domain.ConvStateActive,
		domain.ConvStateWaitingForReply,
		domain.ConvStateDeclined,
		domain.ConvStateOptedOut,
		domain.ConvStatePaused,
		domain.ConvStateCancelled,
	},
	domain.ConvStateActive: {
		domain.ConvStateWaitingForReply,
		domain.ConvStateCompleted,
		domain.ConvStatePaused,
		domain.ConvStateOptedOut,
		domain.ConvStateDeclined,
		domain.ConvStateCancelled,
	},
	domain.ConvStateWaitingForReply: {
		domain.ConvStateActive,
		domain.ConvStateCompleted,
		domain.ConvStateDeclined,
		domain.ConvStateOptedOut,
		domain.ConvStatePaused,
		domain.ConvStateCancelled,
	},
	domain.ConvStatePaused: {
		domain.ConvStateActive,
		domain.ConvStateWaitingForReply,
		domain.ConvStateAwaitingApproval,
		domain.ConvStateAwaitingConsent,
		domain.ConvStateCompleted,
		domain.ConvStateDeclined,
		domain.ConvStateCancelled,
	},
	domain.ConvStateCompleted: {},
	domain.ConvStateDeclined:  {},
	domain.ConvStateOptedOut:  {},
	domain.ConvStateCancelled: {},
}

// CanTransition validates if the transition from current to target is permitted
func CanTransition(current, target domain.ConversationState) bool {
	if current == target {
		return true
	}
	allowed, ok := validTransitions[current]
	if !ok {
		return false
	}
	for _, s := range allowed {
		if s == target {
			return true
		}
	}
	return false
}

// Transition validates and returns an error if transition is illegal
func Transition(current, target domain.ConversationState) error {
	if !CanTransition(current, target) {
		return fmt.Errorf("illegal conversation transition from %s to %s", current, target)
	}
	return nil
}
