from datetime import datetime
from typing import TYPE_CHECKING

import pandas as pd

from twainmq.agent_base import TwainMQBase

if TYPE_CHECKING:
    from .core import Twain

class SimpleCleaner(TwainMQBase):
    def __init__(self, twain: "Twain", topic: str, delete_after_days: int):
        """
        Create a simple cleaner for a given topic.  The simple cleaner simply deletes
        blocks of messages from a topic once they are older than a given number of days.

        Parameters
        ----------
        twain : Twain
            The TwainMQ instance backing this consumer.
        topic : str
            The topic to be cleaned from.
        delete_after_days : int
            The number of days after which messages are eligible for deletion.
        """
        super().__init__(twain, topic)
        self._twain = twain
        self._topic = topic
        self._delete_after_days = delete_after_days

    def clean(self):
        age_of_chunks = {f: (datetime.now().date() - pd.to_datetime(f.stem.split("-")[-1].split("_")[0], format="%Y%m%d").date()).days for f in self._topic_dir.iterdir()}
        files_to_delete = [f for f, d in age_of_chunks.items() if d > self._delete_after_days]
        for f in files_to_delete:
            f.unlink(missing_ok=True)

    