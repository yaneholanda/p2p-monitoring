import argparse
import logging
import json
from datetime import datetime
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.options.pipeline_options import SetupOptions
from apache_beam.options.pipeline_options import StandardOptions

class ParseTransaction(beam.DoFn):
    def process(self, element):
        try:
            data = json.loads(element.decode("utf-8"))
            yield data
        except Exception as e:
            logging.error(f"Error parsing JSON: {e}")

class CreateBigtableRow(beam.DoFn):
    def __init__(self, project_id, instance_id, table_id):
        self.project_id = project_id
        self.instance_id = instance_id
        self.table_id = table_id

    def setup(self):
        from google.cloud.bigtable import row
        # This function runs on Dataflow workers, doing Bigtable specific imports here
        pass

    def process(self, element):
        from google.cloud.bigtable import row
        import struct
        import time
        
        # Row key based on timestamp to ensure chronological queries, appended with tx_id to avoid collisions
        timestamp_str = str(int(element.get('timestamp', time.time()) * 1000))
        row_key = f"{timestamp_str}#{element['tx_id']}".encode("utf-8")
        
        # Create a DirectRow
        direct_row = row.DirectRow(row_key)
        
        # We store everything in a single Column Family 'anomaly_cf'
        cf_id = "anomaly_data"
        
        direct_row.set_cell(cf_id, b"item", str(element.get('item', '')).encode("utf-8"))
        direct_row.set_cell(cf_id, b"amount", str(element.get('amount', 0)).encode("utf-8"))
        direct_row.set_cell(cf_id, b"health_score", str(element.get('health_score', 0)).encode("utf-8"))
        direct_row.set_cell(cf_id, b"store_id", str(element.get('store_id', '')).encode("utf-8"))
        
        yield direct_row

def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument(
        '--input_subscription',
        required=True,
        help='Input PubSub subscription of the form "projects/<PROJECT>/subscriptions/<SUBSCRIPTION>".'
    )
    parser.add_argument(
        '--bt_instance',
        required=True,
        help='Bigtable instance ID.'
    )
    parser.add_argument(
        '--bt_table',
        required=True,
        help='Bigtable table ID.'
    )
    parser.add_argument(
        '--bt_project',
        required=True,
        help='GCP Project ID for Bigtable.'
    )
    
    known_args, pipeline_args = parser.parse_known_args(argv)

    pipeline_options = PipelineOptions(pipeline_args)
    pipeline_options.view_as(SetupOptions).save_main_session = True
    # We must use streaming pipeline to read from Pub/Sub
    pipeline_options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=pipeline_options) as p:
        # Read from Pub/Sub
        messages = (
            p 
            | 'ReadFromPubSub' >> beam.io.ReadFromPubSub(subscription=known_args.input_subscription)
            | 'ParseJSON' >> beam.ParDo(ParseTransaction())
        )

        # Convert to Bigtable Row mutations
        bt_rows = messages | 'CreateBigtableRow' >> beam.ParDo(
            CreateBigtableRow(known_args.bt_project, known_args.bt_instance, known_args.bt_table)
        )

        # Write to Bigtable
        # Note: In production you would use beam.io.gcp.bigtableio.WriteToBigTable
        # However, it requires a specific configuration class. For simplicity,
        # we configure using the standard parameters:
        _ = bt_rows | 'WriteToBigtable' >> beam.io.WriteToBigTable(
            project_id=known_args.bt_project,
            instance_id=known_args.bt_instance,
            table_id=known_args.bt_table
        )

if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    run()
