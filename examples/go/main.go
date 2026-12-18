// Reads a Confluence site through the gRPC proxy: lists spaces, streams one
// space's pages and fetches a page body in storage format.
//
// Run ./generate.sh once, then:
//
//	CONFLUENCE_GRPC_TARGET=localhost:9095 go run .
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "confluence-example/gen/ai/pipestream/confluence/v1"
)

func main() {
	target := os.Getenv("CONFLUENCE_GRPC_TARGET")
	if target == "" {
		target = "localhost:9095"
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("dial %s: %v", target, err)
	}
	defer conn.Close()
	client := pb.NewConfluenceServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	spaceStream, err := client.StreamSpaces(ctx, &pb.StreamSpacesRequest{})
	if err != nil {
		log.Fatalf("stream spaces: %v", err)
	}
	var spaces []*pb.Space
	for {
		resp, err := spaceStream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			log.Fatalf("stream spaces: %v", err)
		}
		spaces = append(spaces, resp.GetSpace())
	}
	for _, space := range spaces {
		fmt.Printf("space %q id=%s name=%q\n", space.GetKey(), space.GetId(), space.GetName())
	}
	if len(spaces) == 0 {
		return
	}
	space := spaces[0]

	// Stream every page of the first space; keep the first page id.
	pages, err := client.ListPages(ctx, &pb.ListPagesRequest{SpaceId: space.GetId()})
	if err != nil {
		log.Fatalf("list pages: %v", err)
	}
	firstPageID := ""
	for {
		response, err := pages.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			log.Fatalf("page stream: %v", err)
		}
		page := response.GetPage()
		if firstPageID == "" {
			firstPageID = page.GetId()
		}
		fmt.Printf("page %s %q\n", page.GetId(), page.GetTitle())
	}

	if firstPageID != "" {
		got, err := client.GetPage(ctx, &pb.GetPageRequest{
			Id:         firstPageID,
			BodyFormat: pb.BodyFormat_BODY_FORMAT_STORAGE_XHTML,
		})
		if err != nil {
			log.Fatalf("get page: %v", err)
		}
		body := got.GetPage().GetBody().GetStorage().GetValue()
		fmt.Printf("page %q storage body: %d chars\n", got.GetPage().GetTitle(), len(body))
	}
}
