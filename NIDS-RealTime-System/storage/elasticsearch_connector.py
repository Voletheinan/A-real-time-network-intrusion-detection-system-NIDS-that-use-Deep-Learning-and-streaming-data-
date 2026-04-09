from __future__ import annotations

from typing import Any, Dict, List

from elasticsearch import Elasticsearch

# Simple Elasticsearch connector for writing documents to a specified index
class ElasticsearchConnector:
    def __init__(self, hosts: List[str], index: str):
        self.client = Elasticsearch(hosts=hosts)
        self.index = index

    def write_event(self, doc: Dict[str, Any]) -> None:
        self.client.index(index=self.index, document=doc)
