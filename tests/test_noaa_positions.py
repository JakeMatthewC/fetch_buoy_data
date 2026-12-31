"""The bug: every NOAA deployment was stored at the station's current position, so 42055
was 18 km off for the years before March 2023."""
import xml.etree.ElementTree as ET

import pandas as pd

from fetch_data.noaa_positions import position_history, split_by_position

# 42055 and part of 41010, as NDBC publishes them
METADATA = ET.fromstring("""<stations>
 <station id="42055" name="BAY OF CAMPECHE">
  <history start="2023-03-30" stop="" lat="22.14" lng="-94.112"/>
  <history start="2023-03-29" stop="2023-03-30" lat="22.124" lng="-93.941"/>
  <history start="2018-02-17" stop="2023-03-29" lat="22.124" lng="-93.941"/>
  <history start="2016-03-28" stop="2018-02-17" lat="22.124" lng="-93.941"/>
  <history start="2014-04-06" stop="2016-03-28" lat="22.203" lng="-94.0"/>
 </station>
 <station id="X">
  <history start="2020-06-01" stop="" lat="3" lng="3"/>
  <history start="2020-06-01" stop="2020-06-01" lat="2" lng="2"/>
  <history start="2019-01-01" stop="2020-06-01" lat="1" lng="1"/>
 </station>
</stations>""")


def utc(s):
    return pd.Timestamp(s, tz="UTC")


def positions(station, start, end):
    return split_by_position(position_history(METADATA, station), utc(start), utc(end))


def test_a_year_with_a_move_is_split_where_the_buoy_moved():
    assert positions("42055", "2023-01-01 00:10", "2023-12-31 23:40") == [
        (utc("2023-01-01 00:10"), utc("2023-03-29 23:59"), 22.124, -93.941),
        (utc("2023-03-30 00:00"), utc("2023-12-31 23:40"), 22.14, -94.112)]


def test_a_past_year_has_its_own_position():
    assert positions("42055", "2015-01-01", "2015-12-31 23:50") == [
        (utc("2015-01-01"), utc("2015-12-31 23:50"), 22.203, -94.0)]


def test_a_service_visit_without_a_move_does_not_split():
    assert len(positions("42055", "2018-01-01", "2018-12-31")) == 1


def test_records_older_than_the_history_use_the_first_position():
    assert positions("42055", "2010-01-01", "2010-02-01")[0][2:] == (22.203, -94.0)


def test_the_later_of_two_entries_on_one_day_counts():
    assert [p[2:] for p in positions("X", "2020-01-01", "2020-12-31")] == [(1, 1), (3, 3)]
    assert [p[2:] for p in positions("X", "2020-06-01", "2020-12-31")] == [(3, 3)]


def test_unknown_station_has_no_history():
    assert position_history(METADATA, "99999") == []
