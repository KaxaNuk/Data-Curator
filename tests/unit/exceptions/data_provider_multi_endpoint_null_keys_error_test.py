import pyarrow

from kaxanuk.data_curator.exceptions import DataProviderMultiEndpointNullKeysError


class TestDunderInit:
    def test_records_of_each_endpoint_listed(self):
        error = DataProviderMultiEndpointNullKeysError(
            key_column_names=['date'],
            null_key_records={
                '/unadjusted': pyarrow.table({
                    'date': pyarrow.array(
                        [None],
                        type=pyarrow.date32(),
                    ),
                    'close': [
                        10.5,
                    ],
                }),
                '/split-adjusted': pyarrow.table({
                    'date': pyarrow.array(
                        [None],
                        type=pyarrow.date32(),
                    ),
                    'close': [
                        5.25,
                    ],
                }),
            },
        )
        expected = "\n\t".join([
            "Endpoints returned records without a value in any of their primary key columns, date:",
            "/unadjusted: date=None, close=10.5",
            "/split-adjusted: date=None, close=5.25",
        ])

        assert str(error) == expected

    def test_records_beyond_limit_counted(self):
        error = DataProviderMultiEndpointNullKeysError(
            key_column_names=['date'],
            null_key_records={
                '/unadjusted': pyarrow.table({
                    'date': pyarrow.array(
                        [None, None, None, None, None, None, None],
                        type=pyarrow.date32(),
                    ),
                    'close': [
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                    ],
                }),
            },
        )
        expected = "\n\t".join([
            "Endpoints returned records without a value in any of their primary key columns, date:",
            "/unadjusted: date=None, close=1",
            "/unadjusted: date=None, close=2",
            "/unadjusted: date=None, close=3",
            "/unadjusted: date=None, close=4",
            "/unadjusted: date=None, close=5",
            "/unadjusted: and 2 more",
        ])

        assert str(error) == expected
