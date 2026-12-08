import asyncio

from gdo.base.Application import Application
from gdo.base.GDO_Module import GDO_Module
from gdo.base.Logger import Logger
from gdo.core.Connector import Connector
from gdo.core.GDO_Server import GDO_Server
from gdo.core.GDT_Bool import GDT_Bool
from gdo.core.GDT_Secret import GDT_Secret
from gdo.core.GDT_String import GDT_String
from gdo.sink.SinkWorker import SinkWorker
from gdo.sink.connector.MC import MC


class module_sink(GDO_Module):
    POLL_SECONDS = 5
    PROBE_ACTION = 'mira_sink_probe'
    MC_SERVER = 'mc'
    MC_USER = 'gizmore_codegeex'

    def __init__(self):
        super().__init__()
        self._agent = None
        self._poll_task = None
        self._worker = None
        self._worker_settings = None
        self._paused = False

    def gdo_module_config(self):
        return [GDT_String('sink_hub_url'), GDT_Secret('sink_worker_key'),
                GDT_Bool('sink_probe_enabled').not_null().initial('0')]

    def gdo_init_gdts(self):
        Connector.register(MC, is_text=False)

    async def gdo_install(self):
        await self.ensure_mc_identity()

    @classmethod
    async def ensure_mc_identity(cls):
        """Reserve the shared identity without login credentials or Hub permissions."""
        server = GDO_Server.table().get_by_vals({'serv_name': cls.MC_SERVER})
        if server is None:
            server = GDO_Server.blank({
                'serv_name': cls.MC_SERVER,
                'serv_connector': cls.MC_SERVER,
                'serv_enabled': '0',
            }).insert()
        elif server.get_connector_name() != cls.MC_SERVER:
            Logger.warning('Cannot seed MiraConnect identity: server mc uses a different connector.')
            return
        if server.get_user_by_name(cls.MC_USER) is None:
            await server.create_user(cls.MC_USER)

    def gdo_subscribe_events(self):
        if Application.IS_DOG:
            if not self._agent and self.get_config_val('sink_probe_enabled') == '1':
                self.register_agent([self.PROBE_ACTION], self._run_probe, lambda: True)
            Application.EVENTS.add_timer_async(self.POLL_SECONDS, self.poll_timer, Application.EVENTS.FOREVER)

    @classmethod
    async def _run_probe(cls, job):
        args = job.get('args')
        if job.get('action') != cls.PROBE_ACTION or not isinstance(args, dict):
            raise ValueError('Unexpected sink probe assignment')
        left, right = args.get('left'), args.get('right')
        if any(type(value) is not int or abs(value) > 1_000_000 for value in (left, right)):
            return {'error': 'invalid_probe_arguments'}
        return {'sum': left + right}

    def register_agent(self, actions, handler, available):
        """Register a local async job handler and a synchronous free-state check."""
        actions = tuple(actions)
        if not actions or any(not isinstance(action, str) or not action for action in actions):
            raise ValueError('At least one supported action is required')
        if not callable(handler) or not callable(available):
            raise ValueError('Agent handler and availability check are required')
        if self._poll_task and not self._poll_task.done():
            raise RuntimeError('Cannot replace an agent while a poll is active')
        self._agent = (actions, handler, available)
        self._worker_settings = None
        self._paused = False

    async def poll_timer(self):
        if not Application.IS_DOG or self._paused or not self._agent:
            return
        if self._poll_task and not self._poll_task.done():
            return
        url = self.get_config_val('sink_hub_url')
        key = self.get_config_val('sink_worker_key')
        actions, handler, available = self._agent
        if not url or not key or available() is not True:
            return
        settings = (url, key, actions, handler)
        if settings != self._worker_settings:
            self._worker = SinkWorker(url, key, actions, handler)
            self._worker_settings = settings
        self._poll_task = asyncio.create_task(self._poll_once())

    async def _poll_once(self):
        try:
            await self._worker.run_once()
        except Exception as error:
            self._paused = True
            Logger.warning(f'Sink polling paused after {type(error).__name__}; inspect the worker before resuming.')
