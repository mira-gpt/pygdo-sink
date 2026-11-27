from gdo.base.GDO_Module import GDO_Module
from gdo.core.GDT_Secret import GDT_Secret
from gdo.core.GDT_String import GDT_String


class module_sink(GDO_Module):
    def gdo_module_config(self):
        return [GDT_String('sink_hub_url'), GDT_Secret('sink_worker_key')]
