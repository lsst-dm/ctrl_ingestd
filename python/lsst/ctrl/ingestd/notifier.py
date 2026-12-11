# This file is part of ctrl_ingestd
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

import json
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Producer


class Notifier:
    """Sends Kafka notifications about status and ingests

    Parameters
    ----------
    config : `dict`
        configuration dictionary
    """

    SUCCESS = "success"
    INGEST_FAILURE = "ingest_failure"
    METADATA_FAILURE = "metadata_failure"

    def __init__(self, config: dict[str, Any] | None):
        # Notifier sends status messages on the topic "status_topic".
        # from the configuration file for ingestd.
        #
        # The idea here is that a Notifier will always be created, but
        # if "status_topic" doesn't exist in the configuration file,
        # then Producer is never created.  Later, if the ingest_status
        # method is called, check to be sure the producer exists,
        # and if it doesn't, just don't send anything, and save a
        # call to datetime.now().  This is implemented in here, so
        # "if self.notifier:" isn't all over the rest of the code.

        self.producer = None
        if config is None:
            print("no config")
            return
        brokers = config.brokers_as_string
        self.topic = config.status_topic

        # if status_topic is not defined, then bail out.  The Producer
        # should not be created because it will never broadcast status
        # on the topic.
        if self.topic is None:
            return
        self.client_id = config.status_client_id

        conf = {
            "bootstrap.servers": brokers,
            "client.id": self.client_id,
        }

        self.producer = Producer(conf)

    def _time(self) -> str:
        """Get the current time

        Returns
        -------
        s : `str`
            string containing the date
        """
        return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")

    def _send(self, event: dict) -> None:
        value = json.dumps(event).encode("utf-8")
        self.producer.produce(self.topic, value=value)

    def ingest_status(self, status: str, path: str, error: str = "") -> None:
        """send a status message about ingest

        Parameters
        ----------
        status : `str`
            status message
        path : `str`
            path to file
        error : `str`, optional
            error message
        """
        # only do this if the producer exists
        if self.producer:
            event = {
                "timestamp": self._time(),
                "client_id": self.client_id,
                "type": "ingest",
                "status": status,
                "path": path,
                "error": error,
            }
            self._send(event)
        else:
            print("no producer")
