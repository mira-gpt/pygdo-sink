import asyncio
import json
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class SinkWorker:
    """Single-slot worker; the caller supplies the actual job handler."""

    def __init__(self, hub_url, worker_key, actions, handler, *, allow_http=False):
        url = urlsplit(hub_url)
        if not url.netloc or url.scheme not in (('https', 'http') if allow_http else ('https',)):
            raise ValueError('A valid HTTPS hub URL is required')
        if url.username or url.password or url.query or url.fragment:
            raise ValueError('Hub URL must not contain credentials, query or fragment')
        if not worker_key or '\n' in worker_key or '\r' in worker_key:
            raise ValueError('A valid worker key is required')
        self._hub_url = hub_url.rstrip('/')
        self._worker_key = worker_key
        self._actions = list(actions)
        self._handler = handler
        self._lock = asyncio.Lock()

    def _post(self, path, payload):
        form = {key: json.dumps(value) if isinstance(value, (dict, list)) else value
                for key, value in payload.items()}
        request = Request(self._hub_url + path, data=urlencode(form).encode(),
                          headers={'Authorization': 'Bearer ' + self._worker_key,
                                   'Content-Type': 'application/x-www-form-urlencoded'}, method='POST')
        try:
            with build_opener(NoRedirect()).open(request, timeout=15) as response:
                if response.status == 204:
                    return None
                return json.load(response)
        except HTTPError as error:
            # Never include a request URL or credential in an exception message.
            raise RuntimeError(f'Hub request failed: HTTP {error.code}') from None

    async def run_once(self):
        if self._lock.locked():
            return False
        async with self._lock:
            job = await asyncio.to_thread(self._post, '/hub.free.json', {'actions': ','.join(self._actions)})
            if job is None:
                return False
            if not isinstance(job, dict) or not job.get('job'):
                raise ValueError('Invalid hub assignment')
            result = await self._handler(job)
            await asyncio.to_thread(self._post, '/hub.done.json', {'job': job['job'], 'result': result})
            return True
