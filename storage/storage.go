// Shranjujemo podatke kar v pomnilniku, ce se proces ustavi se podatki zgubijo

package storage

import (
	"context"
	"fmt"
	"sync"

	"github.com/Rojsn/klepec/proto/klepec"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Hrani zgodovino pog. uporabnikov
type Storage struct {
	users          map[int64]*klepec.User
	conversations  map[int64][]*klepec.Turn
	mutex          sync.RWMutex
	nextUserID     int64
	lastSeq        map[int64]int64
	totalTokens    map[int64]int64
	appendRequests map[int64]map[string]*klepec.AppendTurnResponse
	createRequests map[string]*klepec.User
	resetRequests  map[int64]map[string]bool
}

func NewStorage() *Storage {
	return &Storage{
		users:          make(map[int64]*klepec.User),
		conversations:  make(map[int64][]*klepec.Turn),
		lastSeq:        make(map[int64]int64),
		totalTokens:    make(map[int64]int64),
		nextUserID:     1,
		appendRequests: make(map[int64]map[string]*klepec.AppendTurnResponse),
		createRequests: make(map[string]*klepec.User),
		resetRequests:  make(map[int64]map[string]bool),
	}
}

func (s *Storage) CreateUser(ctx context.Context, req *klepec.CreateUserRequest) (*klepec.User, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if req == nil {
		return nil, fmt.Errorf("%w: req ne sme bit prazen", ErrInvalidArgument)
	}
	if req.Name == "" {
		return nil, fmt.Errorf("%w: ime uporabnika ne sme bit prazno", ErrInvalidArgument)
	}
	if req.RequestId == "" {
		return nil, fmt.Errorf("%w: reqID je prazen", ErrInvalidArgument)
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	prejsnjiUporabnik, obstaja := s.createRequests[req.RequestId]
	if obstaja {
		kopija := proto.Clone(prejsnjiUporabnik).(*klepec.User)
		return kopija, nil
	}

	uporabnik := &klepec.User{
		Id:   s.nextUserID,
		Name: req.Name,
	}

	s.nextUserID += 1
	s.users[uporabnik.Id] = uporabnik

	s.createRequests[req.RequestId] = uporabnik

	return proto.Clone(uporabnik).(*klepec.User), nil
}

func (s *Storage) AppendTurn(ctx context.Context, req *klepec.AppendTurnRequest) (*klepec.AppendTurnResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if req == nil {
		return nil, fmt.Errorf("%w: req ne sme bit prazen", ErrInvalidArgument)
	}
	if req.UserId <= 0 {
		return nil, fmt.Errorf("%w: userID ne sme bit 0", ErrInvalidArgument)
	}
	if req.UserText == "" {
		return nil, fmt.Errorf("%w: sporocilo ne sme bit prazno", ErrInvalidArgument)
	}
	if req.PromptTokens < 0 || req.AnswerTokens < 0 {
		return nil, fmt.Errorf("%w: tokenov je manj kot 0", ErrInvalidArgument)
	}
	if req.RequestId == "" {
		return nil, fmt.Errorf("%w: reqID je prazen", ErrInvalidArgument)
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	_, obstaja := s.users[req.UserId]
	if !obstaja {
		return nil, ErrUserNotFound
	}

	if s.appendRequests[req.UserId] == nil {
		s.appendRequests[req.UserId] = make(map[string]*klepec.AppendTurnResponse)
	}

	prejsnjiOdgovor, obstaja := s.appendRequests[req.UserId][req.RequestId]
	if obstaja {
		kopija := proto.Clone(prejsnjiOdgovor).(*klepec.AppendTurnResponse)
		kopija.Duplicate = true
		return kopija, nil
	}

	s.lastSeq[req.UserId]++
	trn := &klepec.Turn{
		Seq:           s.lastSeq[req.UserId],
		UserText:      req.UserText,
		AssistantText: req.AssistantText,
		CreatedAt:     timestamppb.Now(),
	}

	s.conversations[req.UserId] = append(s.conversations[req.UserId], trn)
	s.totalTokens[req.UserId] += int64(req.PromptTokens) + int64(req.AnswerTokens)

	usage := &klepec.TokenUsage{
		PromptTokens: req.PromptTokens,
		AnswerTokens: req.AnswerTokens,
		TotalTokens:  s.totalTokens[req.UserId],
	}

	response := &klepec.AppendTurnResponse{
		Turn:      trn,
		Usage:     usage,
		Duplicate: false,
	}

	s.appendRequests[req.UserId][req.RequestId] = proto.Clone(response).(*klepec.AppendTurnResponse)

	return proto.Clone(response).(*klepec.AppendTurnResponse), nil
}

func (s *Storage) GetHistory(ctx context.Context, req *klepec.GetHistoryRequest) (*klepec.GetHistoryResponse, error) {

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if req == nil {
		return nil, fmt.Errorf("%w: req ne sme bit prazen", ErrInvalidArgument)
	}
	if req.UserId <= 0 {
		return nil, fmt.Errorf("%w: userID ne sme bit 0", ErrInvalidArgument)
	}
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	_, obstaja := s.users[req.UserId]
	if !obstaja {
		return nil, ErrUserNotFound
	}
	zgodovina := s.conversations[req.UserId]
	kopija := make([]*klepec.Turn, len(zgodovina))
	for i := range zgodovina {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		kopija[i] = proto.Clone(zgodovina[i]).(*klepec.Turn)
	}

	response := &klepec.GetHistoryResponse{Turns: kopija}
	return response, nil
}

func (s *Storage) ResetConversation(ctx context.Context,
	req *klepec.ResetConversationRequest) (*emptypb.Empty, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if req == nil {
		return nil, fmt.Errorf("%w: req ne sme bit prazen", ErrInvalidArgument)
	}
	if req.UserId <= 0 {
		return nil, fmt.Errorf("%w: userID ne sme bit 0", ErrInvalidArgument)
	}
	if req.RequestId == "" {
		return nil, fmt.Errorf("%w: reqID ne sme biti prazn", ErrInvalidArgument)
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	_, obstaja := s.users[req.UserId]
	if !obstaja {
		return nil, ErrUserNotFound
	}

	if s.resetRequests[req.UserId] == nil {
		s.resetRequests[req.UserId] = make(map[string]bool)
	}

	if s.resetRequests[req.UserId][req.RequestId] {
		return &emptypb.Empty{}, nil
	}

	delete(s.conversations, req.UserId)
	s.resetRequests[req.UserId][req.RequestId] = true
	return &emptypb.Empty{}, nil
}
