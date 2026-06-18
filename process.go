package main

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

type State string

const (
	StateNew                 State = "Новый"
	StateApplicationAccepted State = "ЗаявкаПринята"
	StateResourceReserved    State = "РесурсЗабронирован"
	StateAccessGranted       State = "ДоступВыдан"
	StateCompleted           State = "Завершён"
	StateCompensationDone    State = "КомпенсацияВыполнена"
	StateError               State = "Ошибка"
)

type Event string

const (
	EventAcceptApplication Event = "ПринятьЗаявку"
	EventReserve           Event = "Забронировать"
	EventGrantAccess       Event = "ВыдатьДоступ"
	EventComplete          Event = "Завершить"
)

var (
	ErrInvalidTransition = errors.New("invalid transition")
	ErrProcessNotFound   = errors.New("process not found")
	ErrAlreadyExists     = errors.New("process already exists")
)

var transitions = map[State]map[Event]State{
	StateNew: {
		EventAcceptApplication: StateApplicationAccepted,
	},
	StateApplicationAccepted: {
		EventReserve: StateResourceReserved,
	},
	StateResourceReserved: {
		EventGrantAccess: StateAccessGranted,
	},
	StateAccessGranted: {
		EventComplete: StateCompleted,
	},
}

type idempotentRecord struct {
	PreviousState State
	ResultState   State
	Timestamp     time.Time
}

type Process struct {
	mu              sync.Mutex
	Key             string
	State           State
	processedEvents map[string]idempotentRecord
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

type TransitionResult struct {
	PreviousState    State
	NewState         State
	IdempotentReplay bool
	Compensated      bool
}

func (p *Process) Apply(idempotencyKey string, event Event, simulateFailure bool) (TransitionResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if record, seen := p.processedEvents[idempotencyKey]; seen {
		return TransitionResult{
			PreviousState:    record.PreviousState,
			NewState:         record.ResultState,
			IdempotentReplay: true,
		}, nil
	}

	previousState := p.State

	stateTransitions, hasTransitions := transitions[p.State]
	if !hasTransitions {
		return TransitionResult{}, fmt.Errorf("%w: процесс находится в терминальном состоянии %s", ErrInvalidTransition, p.State)
	}

	nextState, validEvent := stateTransitions[event]
	if !validEvent {
		return TransitionResult{}, fmt.Errorf("%w: событие %s недопустимо в состоянии %s", ErrInvalidTransition, event, p.State)
	}

	compensated := false
	now := time.Now()

	if simulateFailure {
		if p.State == StateResourceReserved && event == EventGrantAccess {
			p.State = StateCompensationDone
			compensated = true
		} else {
			p.State = StateError
		}
	} else {
		p.State = nextState
	}

	p.UpdatedAt = now
	p.processedEvents[idempotencyKey] = idempotentRecord{
		PreviousState: previousState,
		ResultState:   p.State,
		Timestamp:     now,
	}

	return TransitionResult{
		PreviousState: previousState,
		NewState:      p.State,
		Compensated:   compensated,
	}, nil
}

func (p *Process) CurrentState() State {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.State
}

type Store struct {
	mu        sync.RWMutex
	processes map[string]*Process
}

func NewStore() *Store {
	return &Store{processes: make(map[string]*Process)}
}

func (s *Store) Create(key string) (*Process, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.processes[key]; exists {
		return nil, fmt.Errorf("%w: %s", ErrAlreadyExists, key)
	}
	now := time.Now()
	p := &Process{
		Key:             key,
		State:           StateNew,
		processedEvents: make(map[string]idempotentRecord),
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	s.processes[key] = p
	return p, nil
}

func (s *Store) Get(key string) (*Process, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, ok := s.processes[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrProcessNotFound, key)
	}
	return p, nil
}

func (s *Store) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.processes)
}
