package getaway

import (
	"context"
	"sync"
	"time"

	"github.com/Rojsn/klepec/proto/klepec"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Za gateway service
type Gateway struct {
	klepec.UnimplementedGatewayServer

	mu sync.Mutex

	// Informacije o storage (samo 1) - to kasneje dodam
	storageInfo *klepec.NodeInfo

	// gRPC povezava za storage server
	storageGrpc klepec.StorageClient

	// Samo 1 strežnik (slice, ker clusterState pričakuje to)
	inferenceInfo    []*klepec.NodeInfo
	last_time_called time.Time
}

func NewGateway(storageGrpc klepec.StorageClient) *Gateway {
	return &Gateway{
		storageGrpc: storageGrpc,
	}
}

// _________________________________________________________________________

// Shrani novega user-ja (v storage) -> posreduje
func (g *Gateway) CreateUser(ctx context.Context,
	req *klepec.CreateUserRequest) (*klepec.User, error) {

	// Posredujem naprej v storage
	user, err := g.storageGrpc.CreateUser(ctx, req)
	if err != nil {
		return nil, err
	}

	return user, nil
}

// ___________________________________________________________________________

// vrne inferenčni strežnik, ki je zadolžen za danega uporabnika
// V najinem primeru je samo eden inferenčni strežnik
func (g *Gateway) GetServingNode(ctx context.Context,
	req *klepec.ServingNodeRequest) (*klepec.ServingNodeResponse, error) {

	// Zaščita pred hkratnim izvajanjem (GetServingNode in Register)
	g.mu.Lock()

	// Inferenčni strežnik ni registriran
	if len(g.inferenceInfo) == 0 {
		return nil, status.Error(codes.Unavailable, "Inference server not registered")
	}

	// V izhodno struktuo "ServingNodeResponse"
	servingNode := &klepec.ServingNodeResponse{
		Node: g.inferenceInfo[0],
	}

	g.mu.Unlock()

	return servingNode, nil
}

// _______________________________________________________________________________

// Poklicano s strani Inferenčnih strežnikov ali shrambe
// Doda inferenčni strežnik, in zapomne si naslov shrambe
func (g *Gateway) Register(ctx context.Context,
	req *klepec.RegisterRequest) (*klepec.ClusterState, error) {

	// Kater tip strežnika je (inferenčni ali shramba)
	tip := req.Node.Type

	// Zaščita pred hkratnim izvajanjem (GetServingNode in Register)
	g.mu.Lock()

	// Shramba
	if tip == 2 {
		g.storageInfo = req.Node
	} else if tip == 1 {

		// Inferenčni strežnik
		g.inferenceInfo = append(g.inferenceInfo, req.Node)
	} else {

		// Unspecified oz ni podano
		return nil, status.Error(codes.InvalidArgument, "Node type is not recognized")

	}

	// V izhodno strukturo
	cluster := &klepec.ClusterState{
		Storage:        g.storageInfo,
		InferenceNodes: g.inferenceInfo,
	}

	g.mu.Unlock()

	return cluster, nil
}

// _____________________________________________________________________________

// Klicana je periodično z vsakim inferenčnim strežnikom (na 5 sekund)
// Če kater od strežnikov preneha klicat, je odstranjen iz seznama
func (g *Gateway) Heartbeat(ctx context.Context,
	req *klepec.HeartbeatRequest) (*klepec.ClusterState, error) {

	// Iz katerega vozlišča je bila funkcija Heartbeat klicana
	node_id := req.GetNodeId()

	// V izhodno strukturo
	cluster := &klepec.ClusterState{
		Storage:        g.storageInfo,
		InferenceNodes: g.inferenceInfo,
	}

	g.mu.Unlock()

	return cluster, nil
}
