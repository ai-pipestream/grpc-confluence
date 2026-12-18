"""Read a Confluence site through the gRPC proxy.

Lists spaces, streams the first space's pages and fetches one page in
storage format.

Run ./generate.sh once, then:

    CONFLUENCE_GRPC_TARGET=localhost:9095 python3 confluence_example.py
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "gen"))

import grpc  # noqa: E402

from ai.pipestream.confluence.v1 import (  # noqa: E402
    confluence_service_pb2 as api,
    confluence_service_pb2_grpc as rpc,
    common_pb2 as common,
)


def main() -> None:
    target = os.environ.get("CONFLUENCE_GRPC_TARGET", "localhost:9095")
    with grpc.insecure_channel(target) as channel:
        stub = rpc.ConfluenceServiceStub(channel)

        spaces = [r.space for r in stub.StreamSpaces(api.StreamSpacesRequest())]
        for space in spaces:
            print(f"space {space.key!r} id={space.id} name={space.name!r}")
        if not spaces:
            return

        # Stream every page of the first space; keep the first page id.
        space = spaces[0]
        first_page_id = None
        for response in stub.ListPages(api.ListPagesRequest(space_id=space.id)):
            page = response.page
            first_page_id = first_page_id or page.id
            print(f"page {page.id} {page.title!r}")

        if first_page_id:
            got = stub.GetPage(api.GetPageRequest(
                id=first_page_id,
                body_format=common.BODY_FORMAT_STORAGE_XHTML))
            body = got.page.body.storage.value
            print(f"page {got.page.title!r} storage body: {len(body)} chars")


if __name__ == "__main__":
    main()
