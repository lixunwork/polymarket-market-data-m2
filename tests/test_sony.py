from types import SimpleNamespace
from unittest import TestCase
from m2.time_sync import observe_clock


class SonyClock(TestCase):
    def sample(self, offset, leap="normal"):
        def run(command, **kwargs):
            if command[0] == "chronyc":
                raise FileNotFoundError
            data = "yes" if command[1] == "show" else f"Leap: {leap}\nOffset: {offset}\n"
            return SimpleNamespace(returncode=0, stdout=data)
        return observe_clock(runner=run)

    def test_last_poll_is_never_used_as_current_correction(self):
        for text, ns in [("+55.890ms", 55890000), ("-23us", -23000)]:
            clock = self.sample(text)
            self.assertEqual(clock["last_poll"]["reported_offset_ns"], ns)
            self.assertIsNone(clock["ntp_offset_ns"])

    def test_no_untrusted_poll(self):
        self.assertNotIn("last_poll", self.sample("unknown"))
        self.assertNotIn("last_poll", self.sample("1s", "unsynchronized"))
