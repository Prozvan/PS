package main

import (
	"log"
	"net"

	klepec "github.com/Rojsn/klepec/proto/klepec"
	"google.golang.org/grpc"
)

func StartGateway(server *Gateway, address string) error {
	lis, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}

	grpcServer := grpc.NewServer()
	klepec.RegisterGatewayServer(grpcServer, server)

	log.Println("Gateway posluša na", lis.Addr())

	return grpcServer.Serve(lis)
}
