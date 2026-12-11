import unittest
from unittest.mock import Mock
import requests
from reliability import validate,retry_get

class ReliabilityTests(unittest.TestCase):
    def test_validation(self):
        good=("1",1,"user","org/repo","PushEvent","2026-01-01T00:00:00Z")
        self.assertIsNone(validate(good))
        self.assertEqual(validate(None),"invalid_shape")
        self.assertEqual(validate(("1",1,"","repo","kind",good[-1])),"missing_text")
        self.assertEqual(validate((*good[:-1],"bad")),"invalid_timestamp")
    def test_retry(self):
        response=Mock(status_code=200)
        get=Mock(side_effect=[requests.Timeout(),requests.ConnectionError(),response])
        sleep=Mock()
        self.assertIs(retry_get("https://example.com",get=get,sleep=sleep),response)
        self.assertEqual([c.args[0] for c in sleep.call_args_list],[1,2])
    def test_exhaustion(self):
        get=Mock(side_effect=requests.Timeout())
        with self.assertRaises(requests.Timeout):
            retry_get("https://example.com",get=get,sleep=Mock())
        self.assertEqual(get.call_count,4)

if __name__=="__main__":
    unittest.main()
