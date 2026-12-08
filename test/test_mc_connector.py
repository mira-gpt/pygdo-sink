from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from gdo.core.Connector import Connector
from gdo.core.GDO_Server import GDO_Server
from gdo.sink.connector.MC import MC
from gdo.sink.module_sink import module_sink


class MCConnectorTest(IsolatedAsyncioTestCase):
    async def test_stub_registers_as_mc_without_a_text_transport(self):
        with (patch.object(Connector, 'AVAILABLE', {}),
              patch.object(Connector, 'TEXT_CONNECTORS', [])):
            module_sink().gdo_init_gdts()
            self.assertIs(MC, Connector.get_by_name('mc'))
            self.assertNotIn('mc', Connector.TEXT_CONNECTORS)
        connector = MC()
        self.assertFalse(await connector.gdo_connect())
        self.assertFalse(connector.is_connected())

    async def test_install_creates_disabled_mc_server_and_unprivileged_user_once(self):
        server = Mock(create_user=AsyncMock())
        server.get_connector_name.return_value = 'mc'
        server.get_user_by_name.side_effect = [None, Mock()]
        with (patch.object(GDO_Server, 'table') as table,
              patch.object(GDO_Server, 'blank') as blank):
            find = table.return_value.get_by_vals
            find.side_effect = [None, server]
            blank.return_value.insert.return_value = server
            sink = module_sink()
            await sink.gdo_install()
            await sink.gdo_install()
        self.assertEqual(2, find.call_count)
        find.assert_called_with({'serv_name': 'mc'})
        blank.assert_called_once_with({
            'serv_name': 'mc',
            'serv_connector': 'mc',
            'serv_enabled': '0',
        })
        blank.return_value.insert.assert_called_once()
        server.create_user.assert_awaited_once_with('gizmore_codegeex')

    async def test_install_leaves_conflicting_server_name_alone(self):
        server = Mock()
        server.get_connector_name.return_value = 'irc'
        with (patch.object(GDO_Server, 'table') as table,
              patch.object(GDO_Server, 'blank') as blank,
              patch('gdo.sink.module_sink.Logger.warning') as warning):
            table.return_value.get_by_vals.return_value = server
            await module_sink().gdo_install()
        blank.assert_not_called()
        server.get_user_by_name.assert_not_called()
        server.create_user.assert_not_called()
        warning.assert_called_once()
