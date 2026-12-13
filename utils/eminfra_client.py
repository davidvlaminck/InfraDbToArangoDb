from API.clients.eminfra.EMInfraClient import EMInfraClient as _Base
from json import dumps


class EMInfraClient(_Base):


    def get_resource_by_cursor(self, resource, cursor=None, page_size=100, expansion_strings=None, filters=None):
        body = {
            "size": page_size,
            "filters": filters or {},
        }
        if cursor:
            body["fromCursor"] = cursor
        if expansion_strings:
            body["expansions"] = {"fields": expansion_strings}
        while True:
            response = self.requester.post(url=f'core/api/otl/{resource}/search', data=dumps(body))
            if response.status_code != 200:
                raise Exception(response.content.decode("utf-8"))
            cursor = response.headers.get('em-paging-next-cursor')
            yield cursor, response.json().get('@graph', [])
            if cursor is None:
                break
            body["fromCursor"] = cursor
