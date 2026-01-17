package main

import (
	"log"
	"mynode/pkg/algorithm"
	"mynode/pkg/node"
	"os"
	"strconv"
)

func main() {
	name := os.Getenv("NODE_NAME")
	PORT := os.Getenv("NODE_PORT")
	role := os.Getenv("ROLE")
	numClient, err := strconv.Atoi(os.Getenv("CLIENT_TOTAL"))

	if err != nil {
		log.Panicf("[main] get environment variable faild: err+%v", err)
	}

	numNodes, err := strconv.Atoi(os.Getenv("NODE_TOTAL"))

	if err != nil {
		log.Panicf("[main] get environment variable faild: err+%v", err)
	}

	log.Printf("[MAIN] %s is running \n", name)

	n, err := node.NewNode(PORT, numNodes, numClient, name)

	if err != nil {
		log.Panicf("[main]New node up filed: err+%v", err)
	}
	log.Println("[main]New node up")

	switch role {
	case "node":
		go algorithm.Pbft_node(n)
	case "client":
		go algorithm.Pbft_client(n)
	default:
		log.Panicf("[main] Role is not define")
	}

	select {}

}
