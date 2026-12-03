import os
import unittest

from eboa.engine.query import Query
from eboa.engine.errors import InputError
import rboa.engine.engine as rboa_engine
from rboa.engine.engine import Engine as EngineReport

class TestQuery(unittest.TestCase):
    def setUp(self):
        self.engine_rboa = EngineReport()
        self.query = Query()
        self.query.clear_db()

    def tearDown(self):
        self.engine_rboa.close_session()
        self.query.close_session()

    def test_query_report(self):

        filename = "report.html"
        file_path = os.path.dirname(os.path.abspath(__file__)) + "/html_inputs/" + filename
        
        data = {"operations": [{
            "mode": "insert",
            "report": {"name": filename,
                       "group": "report_group",
                       "group_description": "Group of reports for testing",
                       "path": file_path,
                       "compress": "true",
                       "generation_mode": "MANUAL",
                       "validity_start": "2018-06-05T02:07:03",
                       "validity_stop": "2018-06-05T08:07:36",
                       "triggering_time": "2018-07-05T02:07:03",
                       "generation_start": "2018-07-05T02:07:10",
                       "generation_stop": "2018-07-05T02:15:10",
                       "generator": "report_generator",
                       "generator_version": "1.0",
                       "values": [{"name": "VALUES",
                                   "type": "object",
                                   "values": [
                                       {"type": "text",
                                        "name": "TEXT",
                                        "value": "TEXT"},
                                       {"type": "boolean",
                                        "name": "BOOLEAN",
                                        "value": "true"},
                                       {"type": "double",
                                        "name": "DOUBLE",
                                        "value": "0.9"},
                                       {"type": "timestamp",
                                        "name": "TIMESTAMP",
                                        "value": "20180712T00:00:00"},
                                       {"type": "geometry",
                                        "name": "GEOMETRY",
                                        "value": "29.012974905944 -118.33483458667 28.8650301641571 -118.372028380632 28.7171766138274 -118.409121707686 28.5693112139334 -118.44612300623 28.4213994944367 -118.483058731035 28.2734085660472 -118.519970531113 28.1253606038163 -118.556849863134 27.9772541759126 -118.593690316835 27.8291247153939 -118.630472520505 27.7544158362332 -118.64900551674 27.7282373644786 -118.48032600682 27.7015162098732 -118.314168792268 27.6742039940042 -118.150246300849 27.6462511775992 -117.98827485961 27.6176070520608 -117.827974178264 27.5882197156561 -117.669066835177 27.5580360448116 -117.511277813618 27.5270016492436 -117.354334035359 27.4950608291016 -117.197963963877 27.4621565093409 -117.041897175848 27.4282301711374 -116.885863967864 27.3932217651372 -116.729594956238 27.3570696128269 -116.572820673713 27.3197103000253 -116.415271199941 27.2810785491022 -116.256675748617 27.241107085821 -116.09676229722 27.1997272484913 -115.935260563566 27.1524952198729 -115.755436839005 27.2270348347386 -115.734960009089 27.3748346522356 -115.694299254844 27.5226008861849 -115.653563616829 27.6702779354428 -115.612760542177 27.8178690071708 -115.571901649363 27.9653506439026 -115.531000691074 28.1127600020619 -115.490011752733 28.2601469756437 -115.44890306179 28.4076546372628 -115.407649898021 28.455192866856 -115.589486631416 28.4968374106496 -115.752807970928 28.5370603096399 -115.91452902381 28.575931293904 -116.074924211465 28.6135193777855 -116.234273707691 28.6498895688451 -116.392847129762 28.6851057860975 -116.550917254638 28.7192301322012 -116.708756374584 28.752323018501 -116.866636764481 28.7844432583843 -117.024831047231 28.8156481533955 -117.183612605748 28.8459935678779 -117.343255995623 28.8755339855462 -117.504037348554 28.9043225601122 -117.666234808407 28.9324111491586 -117.830128960026 28.9598503481156 -117.996003330616 28.9866878706574 -118.164136222141 29.012974905944 -118.33483458667"}
                                   ]
                       }]
            }
        }]
        }
        exit_status = self.engine_rboa.treat_data(data, filename)

        assert exit_status[0]["status"] == rboa_engine.exit_codes["OK"]["status"]

        report = self.query.get_reports(names = {"filter": "report.html", "op": "like"})

        assert len(report) == 1
        
        report = self.query.get_reports(generation_modes = {"filter": "MANUAL", "op": "=="})

        assert len(report) == 1

        report = self.query.get_reports(validity_start_filters = [{"date": "2018-06-05T02:07:03", "op": "=="}],
                                        validity_stop_filters = [{"date": "2018-06-05T08:07:36", "op": "=="}],)

        assert len(report) == 1

        reports = self.query.get_reports()
        validity_duration_in_seconds = (reports[0].validity_stop - reports[0].validity_start).total_seconds()

        report = self.query.get_reports(validity_duration_filters = [{"float": validity_duration_in_seconds, "op": "=="}])

        assert len(report) == 1

        report = self.query.get_reports(triggering_time_filters = [{"date": reports[0].triggering_time.isoformat(), "op": "=="}])

        assert len(report) == 1

        report = self.query.get_reports(generation_start_filters = [{"date": "2018-07-05T02:07:10", "op": "=="}],
                                        generation_stop_filters = [{"date": "2018-07-05T02:15:10", "op": "=="}],)

        assert len(report) == 1

        report = self.query.get_reports(generated = True)

        assert len(report) == 1

        report = self.query.get_reports(compressed = True)

        assert len(report) == 1

        report = self.query.get_reports(generators = {"filter": "report_generator", "op": "=="})

        assert len(report) == 1

        report = self.query.get_reports(generator_version_filters = [{"filter": "1.0", "op": "=="}])

        assert len(report) == 1

        report = self.query.get_reports(generation_error = {"filter": "false", "op": "=="})

        assert len(report) == 1

        report = self.query.get_reports(report_group_uuids = {"filter": str(reports[0].report_group_uuid), "op": "=="})

        assert len(report) == 1

        report = self.query.get_reports(report_uuids = {"filter": str(reports[0].report_uuid), "op": "=="})

        assert len(report) == 1

        report = self.query.get_reports(report_groups = {"filter": "report_group", "op": "=="})

        assert len(report) == 1

        report = self.query.get_reports(statuses = {"filter": "0", "op": "=="})

        assert len(report) == 1


    def test_query_report_alerts(self):

        filename = "report.html"
        file_path = os.path.dirname(os.path.abspath(__file__)) + "/html_inputs/" + filename

        # Insert data
        data = {
                "operations":[
                    {
                        "mode":"insert",
                        "report":{
                            "name":filename,
                            "group":"report_group",
                            "group_description":"Group of reports for testing",
                            "path":file_path,
                            "compress":"true",
                            "generation_mode":"MANUAL",
                            "validity_start":"2018-06-05T02:07:03",
                            "validity_stop":"2018-06-05T08:07:36",
                            "triggering_time":"2018-07-05T02:07:03",
                            "generation_start":"2018-07-05T02:07:10",
                            "generation_stop":"2018-07-05T02:15:10",
                            "generator":"report_generator",
                            "generator_version":"1.0",
                            "values":[
                            {
                                "name":"VALUES",
                                "type":"object",
                                "values":[
                                    {
                                        "type":"text",
                                        "name":"TEXT",
                                        "value":"TEXT"
                                    },
                                    {
                                        "type":"boolean",
                                        "name":"BOOLEAN",
                                        "value":"true"
                                    },
                                    {
                                        "type":"double",
                                        "name":"DOUBLE",
                                        "value":"0.9"
                                    },
                                    {
                                        "type":"timestamp",
                                        "name":"TIMESTAMP",
                                        "value":"20180712T00:00:00"
                                    },
                                    {
                                        "type":"geometry",
                                        "name":"GEOMETRY",
                                        "value":"29.012974905944 -118.33483458667 28.8650301641571 -118.372028380632 28.7171766138274 -118.409121707686 28.5693112139334 -118.44612300623 28.4213994944367 -118.483058731035 28.2734085660472 -118.519970531113 28.1253606038163 -118.556849863134 27.9772541759126 -118.593690316835 27.8291247153939 -118.630472520505 27.7544158362332 -118.64900551674 27.7282373644786 -118.48032600682 27.7015162098732 -118.314168792268 27.6742039940042 -118.150246300849 27.6462511775992 -117.98827485961 27.6176070520608 -117.827974178264 27.5882197156561 -117.669066835177 27.5580360448116 -117.511277813618 27.5270016492436 -117.354334035359 27.4950608291016 -117.197963963877 27.4621565093409 -117.041897175848 27.4282301711374 -116.885863967864 27.3932217651372 -116.729594956238 27.3570696128269 -116.572820673713 27.3197103000253 -116.415271199941 27.2810785491022 -116.256675748617 27.241107085821 -116.09676229722 27.1997272484913 -115.935260563566 27.1524952198729 -115.755436839005 27.2270348347386 -115.734960009089 27.3748346522356 -115.694299254844 27.5226008861849 -115.653563616829 27.6702779354428 -115.612760542177 27.8178690071708 -115.571901649363 27.9653506439026 -115.531000691074 28.1127600020619 -115.490011752733 28.2601469756437 -115.44890306179 28.4076546372628 -115.407649898021 28.455192866856 -115.589486631416 28.4968374106496 -115.752807970928 28.5370603096399 -115.91452902381 28.575931293904 -116.074924211465 28.6135193777855 -116.234273707691 28.6498895688451 -116.392847129762 28.6851057860975 -116.550917254638 28.7192301322012 -116.708756374584 28.752323018501 -116.866636764481 28.7844432583843 -117.024831047231 28.8156481533955 -117.183612605748 28.8459935678779 -117.343255995623 28.8755339855462 -117.504037348554 28.9043225601122 -117.666234808407 28.9324111491586 -117.830128960026 28.9598503481156 -117.996003330616 28.9866878706574 -118.164136222141 29.012974905944 -118.33483458667"
                                    }
                                ]
                            }
                            ]
                        },
                        "alerts":[
                            {
                            "message":"Alert message",
                            "generator":"test",
                            "notification_time":"2018-06-05T08:07:36",
                            "alert_cnf":{
                                "name":"alert_name1",
                                "severity":"critical",
                                "description":"Alert description",
                                "group":"alert_group"
                            }
                            },
                            {
                            "message":"Alert message",
                            "generator":"test",
                            "notification_time":"2018-06-05T08:07:37",
                            "alert_cnf":{
                                "name":"alert_name2",
                                "severity":"warning",
                                "description":"Alert description",
                                "group":"alert_group"
                            }
                            },
                            {
                            "message":"Alert message",
                            "generator":"test",
                            "notification_time":"2018-06-05T08:07:38",
                            "alert_cnf":{
                                "name":"alert_name3",
                                "severity":"major",
                                "description":"Alert description",
                                "group":"alert_group"
                            }
                            }
                        ]
                    }
                ]
                }

        
        exit_status = self.engine_rboa.treat_data(data)
        assert exit_status[0]["status"] == rboa_engine.exit_codes["OK"]["status"]
        
        alerts = self.query.get_report_alerts()

        assert len(alerts) == 3

        kwargs = {"report_names": {"filter": "report.html", "op": "=="}}
        kwargs["report_alert_uuids"] = {"filter": [report_alert.report_alert_uuid for report_alert in self.query.get_report_alerts()], "op": "in"}
        kwargs["report_uuids"] = {"filter": [report.report_uuid for report in self.query.get_reports()], "op": "in"}
        kwargs["report_group_uuids"] = {"filter": [report.report_group_uuid for report in self.query.get_reports()], "op": "in"}
        kwargs["generation_modes"] = {"filter": "MANUAL", "op": "=="}
        kwargs["validity_start_filters"] = [{"date": "2018-06-05T02:07:03", "op": "=="}]
        kwargs["validity_stop_filters"] = [{"date": "2018-06-05T08:07:36", "op": "=="}]
        kwargs["validity_duration_filters"] = [{"float": 21633.0, "op": "=="}]
        kwargs["triggering_time_filters"] = [{"date": "2018-07-05T02:07:03", "op": "=="}]
        kwargs["generation_start_filters"] = [{"date": "2018-07-05T02:07:10", "op": "=="}]
        kwargs["generation_stop_filters"] = [{"date": "2018-07-05T02:15:10", "op": "=="}]
        kwargs["generated"] = True
        kwargs["compressed"] = True
        kwargs["generation_error"] = {"filter": "false", "op": "=="}
        kwargs["report_generators_filters"] = {"filter": "report_generator", "op": "=="}
        kwargs["generator_version_filters"] = [{"filter": "1.0", "op": "=="}]
        kwargs["report_groups"] = {"filter": "report_group", "op": "=="}
        kwargs["names"] = {"filter": "alert_name1", "op": "=="}
        kwargs["severities"] = {"filter": "critical", "op": "=="}
        kwargs["groups"] = {"filter": "alert_group", "op": "=="}
        kwargs["alert_uuids"] = {"filter": [alert.alert_uuid for alert in self.query.get_report_alerts()], "op": "in"}
        kwargs["alert_ingestion_time_filters"] = [{"date": "2018-06-05T08:07:36", "op": ">"}]
        kwargs["generators"] = {"filter": "test", "op": "=="}
        kwargs["notification_time_filters"] = [{"date": "2018-06-05T08:07:36", "op": "=="}]
        
        alerts = self.query.get_report_alerts(**kwargs)

        assert len(alerts) == 1

        kwargs = {"report_names": {"filter": "report.html", "op": "=="}}
        kwargs["report_alert_uuids"] = {"filter": [report_alert.report_alert_uuid for report_alert in self.query.get_report_alerts()], "op": "in"}
        kwargs["report_uuids"] = {"filter": [report.report_uuid for report in self.query.get_reports()], "op": "in"}
        kwargs["report_group_uuids"] = {"filter": [report.report_group_uuid for report in self.query.get_reports()], "op": "in"}
        kwargs["generation_modes"] = {"filter": "MANUAL", "op": "=="}
        kwargs["validity_start_filters"] = [{"date": "2018-06-05T02:07:03", "op": "=="}]
        kwargs["validity_stop_filters"] = [{"date": "2018-06-05T08:07:36", "op": "=="}]
        kwargs["validity_duration_filters"] = [{"float": 21633.0, "op": "=="}]
        kwargs["severities"] = {"filter": ["warning", "major"], "op": "in"}
        
        alerts = self.query.get_report_alerts(**kwargs)

        assert len(alerts) == 2


