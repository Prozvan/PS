package inference

import (
	"context"
	"sync"
	"time"

	"github.com/Rojsn/klepec/proto/klepec"
	"github.com/liminalpurple/llama-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Inferenčni strežnik
type inferenceServer struct {

	// Da lahko implementiram chatService metode
	klepec.UnimplementedChatServiceServer

	// context in model (weights)
	model *LlamaModel

	// Ključavnica za pisanje uporabnikov
	mu      sync.Mutex
	muReset sync.Mutex

	// uporabniki, ki so trenutno povezani (njihovi stream-i)
	upor map[int64]klepec.ChatService_ConnectServer

	// Različica resetiranja za vsakega uporabnika
	resetLookBack map[int64]int64

	// gRPC povezava za storage server
	storageGrpc klepec.StorageClient

	// gRPC povezava za gateway
	gatewayGrpc klepec.GatewayClient

	// Id serverja
	infer_id string
	// Kontekst za prekinjanje heaertbeta-a
	cancelHearthBeat context.CancelFunc

	// Omejeno število zahtev (torej makismalno št zahtev)
	maxZahtev   int
	countZahtev int
}

// Naredi nov inferenčni strežnik
func NewinferenceServer(model *LlamaModel, storageGrpc klepec.StorageClient, gatewayGrpc klepec.GatewayClient) *inferenceServer {
	return &inferenceServer{
		model:         model,
		upor:          make(map[int64]klepec.ChatService_ConnectServer),
		resetLookBack: make(map[int64]int64),
		storageGrpc:   storageGrpc,
		gatewayGrpc:   gatewayGrpc,
		maxZahtev:     3,
	}
}

// Register inferenčni bo v server.go
// func (server *inferenceServer) RegisterToGateWay(){}

// Dodajanje in odstranovanje zahtev tip = (1 za dodat, 2 za odstranit)
// Vrne -1 -> če narobe, 1 -> sprejeto vse
func (server *inferenceServer) zahteva(tip int) int {

	server.mu.Lock()
	defer server.mu.Unlock()

	// Dodajanje zahteve
	if tip == 1 {

		// Ne moramo sprejeti še ene zahteve => zavržemo
		if server.countZahtev >= server.maxZahtev {
			return -1
		}

		server.countZahtev++
		return 1
	} else {
		// Odstrajevanje zahteve

		// za oddstranit
		server.countZahtev--
		return 1
	}
}

// _________________________________________________

// Vzpostavitev Povezave med inferenčnim strežnikom in odjemalcem
// Je gRPC klic : tok strežnika (dobi kot vhod, da lahko vanj pošilja)
func (server *inferenceServer) Connect(
	req *klepec.ConnectRequest,
	stream grpc.ServerStreamingServer[klepec.ConversationEvent]) error {

	// Pridobim user_id (odjemalec, ki se hoče povezat)
	user_id := req.GetUserId()

	// Uporabim ključavnico, saj lahko več odjemalcov dostopa hkrati
	server.mu.Lock()
	// Shranim povezavo uporabnika (stream)
	server.upor[user_id] = stream
	server.mu.Unlock()

	// Pošljem prazno sporočilo nazaj po stream-u (Connected)
	_ = stream.Send(&klepec.ConversationEvent{
		Event: &klepec.ConversationEvent_Connected{
			Connected: &emptypb.Empty{},
		},
	})

	// Dokler odjemalec ne prekine povezave
	<-stream.Context().Done()

	server.mu.Lock()

	// in ustavimo hearthbeat
	server.StopHeartbeat()

	// Odstranimo povezavo uporabnika (stream)
	delete(server.upor, user_id)
	server.mu.Unlock()

	return nil
}

// ________________________________________________________________________

// Vrne vse turn-e za danega uporabnika (kontekst - za življensko dobo zahtevka)
func (server *inferenceServer) GetHistory(ctx context.Context,
	req *klepec.GetHistoryRequest) (*klepec.GetHistoryResponse, error) {

	// ZAHTEVE
	if server.zahteva(1) == -1 {
		return nil, status.Error(codes.ResourceExhausted, "Število zahtev na inferenčnem strežniku je polno")
	}
	defer server.zahteva(2)

	// Pridobim user_id (odjemalec, ki se hoče povezat)
	user_id := req.GetUserId()

	// Pridobim zgodovino iz Storage (s pointer-jem)
	history, err := server.storageGrpc.GetHistory(ctx, &klepec.GetHistoryRequest{
		UserId: user_id,
	})

	// Za deadline_exceeded ->
	if err != nil {
		return nil, err
	}

	// vrnem zgodovino
	return history, nil
}

// ___________________________________________________________________________

func convertTurns2LlamaChat(turns []*klepec.Turn, msg string) []llama.ChatMessage {

	// Uvodno sporočilo sistemu (kaj naj delo oz kako se naj obnaša)
	history := []llama.ChatMessage{
		{Role: "system",
			Content: "Si Klepec, prijazen AI pomočnik. Vedno odgovarjaj izključno v slovenščini, tudi če uporabnik piše brez slovenskih šumnikov. Uporabljaj naravno in slovnično pravilno slovenščino. Ne preklapljaj v hrvaščino, češčino ali druge jezike. Odgovarjaj jasno in jedrnato.",
		},
	}

	// Don't need index
	for _, turn := range turns {

		// Dodajanje v history, vsa že vprašana vprašanja in odgovore
		history = append(history,
			llama.ChatMessage{
				Role:    "user",
				Content: turn.GetUserText(),
			},
			llama.ChatMessage{
				Role:    "assistant",
				Content: turn.GetAssistantText(),
			})
	}

	// Dodam še trenutno vprašanje
	history = append(history, llama.ChatMessage{
		Role:    "user",
		Content: msg,
	})

	return history
}

// Pošlje sporočilo modelu in dobi odgovor (kontekst - za življensko dobo zahtevka)
func (server *inferenceServer) SendMessage(
	ctx context.Context,
	req *klepec.SendMessageRequest) (*klepec.SendMessageResponse, error) {

	// ZAHTEVE
	if server.zahteva(1) == -1 {
		return nil, status.Error(codes.ResourceExhausted, "Število zahtev na inferenčnem strežniku je polno")
	}
	defer server.zahteva(2)

	// Pridobim specifikacije iz SendMessageRequest (odjemalec, ki se hoče povezat)
	user_id := req.GetUserId()
	text := req.GetText()
	req_id := req.GetRequestId()

	// Dobim trenutno različico resetiranj (koliko jih je do zdaj blo)
	server.muReset.Lock()
	version1 := server.resetLookBack[user_id]
	server.muReset.Unlock()

	// Zgodovina pogovor za uporabnika x
	history, err := server.storageGrpc.GetHistory(ctx, &klepec.GetHistoryRequest{
		UserId: user_id,
	})
	if err != nil {
		return nil, err
	}

	// Iz krogov (Turns) naredim llama primeren vhod
	llama_history := convertTurns2LlamaChat(history.GetTurns(), text)

	// Pošljem vprašanje modelu (generira odgovor)
	odg, stTokensPrompt, stTokenAnswer, err := server.model.Chat(ctx, user_id, llama_history)
	if err != nil {
		return nil, err
	}

	// Če se prekliče kontekst med generiranjem in shranjevanjem
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Dobim trenutno različico resetiranj (koliko jih je do zdaj blo)
	// Za situacijo, kjer se pokliče 1 sendMessage in takoj za tem resetConversation
	server.muReset.Lock()
	version2 := server.resetLookBack[user_id]

	// Če sta verziji enaki -> potem shranimo trenutni pogovor
	if version1 == version2 {

		// Shranim nov turn v Storage
		savedTurn, err := server.storageGrpc.AppendTurn(ctx,
			&klepec.AppendTurnRequest{
				UserId:        user_id,
				RequestId:     req_id,
				UserText:      text,
				AssistantText: odg,
				PromptTokens:  stTokensPrompt,
				AnswerTokens:  stTokenAnswer,
			},
		)
		server.muReset.Unlock()
		if err != nil {
			return nil, err
		}

		// Obvestim o dogodku -> Turn
		// Če je še povezan na inferenčni server, mu pošljem sporočilo v obliki Turn
		// Obvestilo o dogodku
		server.mu.Lock()
		stream, ok := server.upor[user_id]
		server.mu.Unlock()

		if ok {
			// Pošljem prazno sporočilo nazaj po stream-u (turn appended)
			_ = stream.Send(&klepec.ConversationEvent{
				Event: &klepec.ConversationEvent_TurnAppended{
					TurnAppended: savedTurn.GetTurn(),
				},
			})

		}

		// Pošljemo nazaj odjemalcu
		return &klepec.SendMessageResponse{
			Turn:  savedTurn.GetTurn(),
			Usage: savedTurn.GetUsage(),
		}, nil
	}

	server.muReset.Unlock()

	// Če nista verziji enaki -> potem ne shranimo trenutni pogovor
	// Vrnem custom error
	return nil, status.Error(codes.Aborted, "conversation was reset")
}

// ____________________________________________________________________

// Odstrani ves pogovor danega uporabnika
func (server *inferenceServer) ResetConversation(
	ctx context.Context,
	req *klepec.ResetConversationRequest) (*emptypb.Empty, error) {

	// ZAHTEVE
	if server.zahteva(1) == -1 {
		return nil, status.Error(codes.ResourceExhausted, "Število zahtev na inferenčnem strežniku je polno")
	}
	defer server.zahteva(2)

	// Pridobim user_id
	user_id := req.GetUserId()

	server.muReset.Lock()

	// Izbrisat pogovor v shrambi (torej resetConversation)
	_, err := server.storageGrpc.ResetConversation(ctx, req)
	if err != nil {
		server.muReset.Unlock()
		return nil, err
	}

	// Povečamo št resetiranj
	server.resetLookBack[user_id]++
	server.muReset.Unlock()

	// Če je še povezan na inferenčni server, mu pošljem sporočilo v obliki Reset
	server.mu.Lock()
	stream, ok := server.upor[user_id]
	server.mu.Unlock()

	// Je povezan trenutno
	if ok {
		// Pošljem prazno sporočilo nazaj po stream-u (Reset)
		_ = stream.Send(&klepec.ConversationEvent{
			Event: &klepec.ConversationEvent_Reset_{
				Reset_: &emptypb.Empty{},
			},
		})

	}

	return &emptypb.Empty{}, nil
}

// ____________________________________________________________________

// Klic funkcije heartbeat v gateway (5 sekund, mogoče malo manj -> zaradi potovanja do funkcije)
// Dobi node gateway-a
func (server *inferenceServer) StartHeartbeat(node *klepec.NodeInfo) error {

	// Shranim Node id, k svojim strežnikom
	server.infer_id = node.GetNodeId()

	// Kontekst, ki ga lahko prekinem - shranim na server
	ctx, cancel := context.WithCancel(context.Background())
	server.cancelHearthBeat = cancel

	// Konstantno pošiljanje hearthbeat-a
	go func() {

		// Na vsake 4 sekunde pošlje oz. prijavi dogodek
		ticker := time.NewTicker(4 * time.Second)
		defer ticker.Stop()

		for {
			select {
			// Sprožen dogodek
			case <-ticker.C:

				// Pošljem heartBeat
				heartCtx, heartCancel := context.WithCancel(context.Background())
				_, err := server.gatewayGrpc.Heartbeat(
					heartCtx,
					&klepec.HeartbeatRequest{
						NodeId: server.infer_id,
					},
				)
				heartCancel()

				// Napaka hearthbeat končan (ni registriran server)
				if err != nil {
					return
				}

			// Se prekine kontekst
			case <-ctx.Done():
				return
			}
		}
	}()

	return nil
}

func (server *inferenceServer) StopHeartbeat() {
	if server.cancelHearthBeat != nil {
		server.cancelHearthBeat()
	}
}
