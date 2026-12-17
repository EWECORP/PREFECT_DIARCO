from datetime import datetime

import pytest
from scripts.send.price_snapshot import initialize_snapshot, validate_current_volume, MARKER


def test_full_current_counts_are_valid_independently_of_legacy_cache_size():
    validate_current_volume(1658778, 0, {"GENERAL":{"rows":845478},"BARRIO":{"rows":813300}}, {}, minimum=1000000)


def test_compensating_growth_cannot_hide_one_origin_volume_drop():
    with pytest.raises(RuntimeError,match="BARRIO"):
        validate_current_volume(1800000,1600000,{"GENERAL":{"rows":1400000},"BARRIO":{"rows":400000}},
                                {"GENERAL":800000,"BARRIO":800000},minimum=1000000)


@pytest.mark.parametrize("rows,evidence", [(10,{"GENERAL":{"rows":10}}), (10,{"GENERAL":{"rows":7},"BARRIO":{"rows":4}})])
def test_missing_origin_or_different_copy_count_is_held(rows,evidence):
    with pytest.raises(RuntimeError):
        validate_current_volume(rows,0,evidence,{},minimum=1)


class Cursor:
    def __init__(self, database="diarco_data", marker=None, exists=False, owner="connexa_user", occupied_view=False):
        self.database,self.marker,self.exists,self.owner=database,marker,exists,owner
        self.occupied_view=occupied_view
        self.statements=[]
    def __enter__(self): return self
    def __exit__(self,*args): pass
    def execute(self,query,params=None):
        self.query=str(query)
        self.statements.append((self.query,params))
    def fetchone(self):
        if "current_database" in self.query:return (self.database,)
        if "pg_get_userbyid" in self.query:return (self.owner,) if self.owner else None
        if "obj_description" in self.query:return (self.marker,) if self.exists else None
        if "relkind" in self.query:return ("r",) if self.occupied_view else None
        raise AssertionError(self.query)


class Connection:
    def __init__(self,cursor):self.c=cursor
    def cursor(self):return self.c


def test_snapshot_plan_only_reads_catalogs():
    cur=Cursor()
    result=initialize_snapshot(Connection(cur),apply=False)
    assert result["status"]=="planned" and result["reader_role"]=="connexa_user"
    assert all(query.startswith("SELECT") for query,_ in cur.statements)


def test_snapshot_provisioning_does_not_write_legacy_rows_and_grants_control_owner():
    cur=Cursor()
    result=initialize_snapshot(Connection(cur),apply=True)
    statements="\n".join(query for query,_ in cur.statements)
    assert result["status"]=="initialized"
    assert "connexa_user" in statements and "GRANT SELECT" in statements
    assert statements.count("CREATE OR REPLACE VIEW")==3
    assert "CREATE UNIQUE INDEX" in statements
    assert not any(word in statements for word in ("TRUNCATE","DELETE FROM","UPDATE src","INSERT INTO src"))


@pytest.mark.parametrize("kwargs,message", [
    ({"database":"connexa_platform_ms"},"diarco_data"),
    ({"owner":None},"control compartido"),
    ({"exists":True,"marker":"another application"},"no pertenece"),
    ({"occupied_view":True},"otra relacion"),
])
def test_snapshot_initializer_fails_closed_on_wrong_target_or_owned_objects(kwargs,message):
    with pytest.raises(RuntimeError,match=message):initialize_snapshot(Connection(Cursor(**kwargs)),apply=True)


def test_snapshot_initializer_can_reconcile_its_existing_namespace():
    cur=Cursor(exists=True,marker=MARKER)
    assert initialize_snapshot(Connection(cur),apply=True)["status"]=="initialized"
    assert not any("CREATE SCHEMA" in q for q,_ in cur.statements)
