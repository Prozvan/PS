package main

// func StartGateway(server *Gateway, address string) error {
// 	lis, err := net.Listen("tcp", address)
// 	if err != nil {
// 		return err
// 	}

// 	grpcServer := grpc.NewServer()
// 	klepec.RegisterGatewayServer(grpcServer, server)

// 	log.Println("Gateway posluša na", lis.Addr())

// 	return grpcServer.Serve(lis)
// }

// Če inferenčni strežnik, ki je odpovedal, ponovno zaženete, se pri prehodu prijavi kot nov strežnik z novim node_id.
