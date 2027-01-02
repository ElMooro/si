"""The newest GDELT batch can be listed before its file is served: the batch before it is read instead."""
from pathlib import Path
import sys, types, unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "source"))
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
import lambda_function as L  # noqa: E402


class Batch(unittest.TestCase):
    def run_with(self, served):
        asked = []

        def csv(url):
            asked.append(url.rsplit("/", 1)[1])
            if asked[-1] not in served:
                raise OSError("404")
            return []
        L._latest_batch_timestamp = lambda: "20261223001500"
        L._fetch_csv_zip = csv
        L.boto3 = types.SimpleNamespace(client=lambda *a, **k: types.SimpleNamespace(put_object=lambda **k: None))
        return L.lambda_handler({}, None), asked

    def test_falls_back_one_batch_then_gives_up_and_keeps_the_last_file(self):
        out, asked = self.run_with({"20261223000000.gkg.csv.zip"})
        self.assertEqual((out["statusCode"], asked), (200, ["20261223001500.gkg.csv.zip", "20261223000000.gkg.csv.zip"]))
        out, asked = self.run_with(set())
        self.assertEqual((out["statusCode"], len(asked)), (502, 2))
        self.assertEqual(len(self.run_with({"20261223001500.gkg.csv.zip"})[1]), 1)


if __name__ == "__main__":
    unittest.main()
