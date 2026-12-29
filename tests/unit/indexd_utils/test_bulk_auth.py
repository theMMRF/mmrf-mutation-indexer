from unittest.mock import patch

from requests import Response

from mutation_indexer.configuration.indexd import IndexD
from mutation_indexer.driver import get_index_client


def test_bulk_lookup_sends_service_credentials() -> None:
    config = IndexD(host="https://indexd.example/", port=443, user="etl", password="test")
    response = Response()
    response.status_code = 200
    response._content = b'[{"did":"file-1"}]'
    with patch("requests.sessions.Session.send", return_value=response) as send:
        docs = get_index_client(config).bulk_request(["file-1"])

    request = send.call_args.args[0]
    assert request.url == config.host + "bulk/documents"
    assert request.headers["Authorization"] == "Basic ZXRsOnRlc3Q="
    assert [doc.did for doc in docs] == ["file-1"]
