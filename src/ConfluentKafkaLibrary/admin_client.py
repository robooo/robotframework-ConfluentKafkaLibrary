import uuid
from confluent_kafka.admin import AdminClient
from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException, TopicCollection, TopicPartition


class KafkaAdminClient():

    def __init__(self):
        self.admin_clients = {}

    def create_admin_client(
        self,
        group_id=None,
        server="127.0.0.1",
        port="9092",
        **kwargs
    ):
        if group_id is None:
            group_id = str(uuid.uuid4())

        admin_client = AdminClient({
            'bootstrap.servers': '{}:{}'.format(server, port),
            **kwargs})

        self.admin_clients[group_id] = admin_client
        return group_id

    def close_admin_client(self, group_id):
        """Close down and terminate the Kafka Admin Client.

        confluent-kafka AdminClient has no ``close()`` method. The underlying librdkafka
        handle is destroyed once the last reference to the client is dropped, which is what
        this keyword does. Without it the client stays alive (and keeps reconnecting)
        until the end of the Robot Framework execution.
        - ``group_id`` (str): id of the admin client returned by `Create Admin Client`.
        """
        if self.admin_clients.pop(group_id, None) is None:
            raise ValueError(f"Admin client with group_id '{group_id}' does not exist!")

    def list_groups(self, group_id, states=None, types=None, request_timeout=10):
        """List consumer groups.
        - ``states`` (list(ConsumerGroupState)): filter consumer groups which are currently in these states.
            For example usage see 'AdminClient List Consumer Groups' at
            examples/test_adminclient.py
            Default: `None`.
        - ``request_timeout`` (int): Maximum response time before timing out.
            Default: `10`.
        """
        states = states or []
        types = types or []

        future = self.admin_clients[group_id].list_consumer_groups(request_timeout=request_timeout, states=set(states), types=set(types))
        return future.result()

    def describe_groups(self, group_id, group_ids, request_timeout=10, **kwargs):
        """Describe consumer groups.
        - ``group_ids`` (list(str)): List of group_ids which need to be described.
        - ``request_timeout`` (int): Maximum response time before timing out.
            Default: `10`.
        """
        response = self.admin_clients[group_id].describe_consumer_groups(group_ids, request_timeout=request_timeout, **kwargs)

        groups_results={}
        for con_id in group_ids:
            try:
                if response[con_id].exception() is None:
                    groups_results[con_id] = response[con_id].result()
                else:
                    groups_results[con_id] = response[con_id].exception()
            except KafkaException as e:
                return f"Failed to describe group {con_id}: {e}"
            except (TypeError, ValueError ) as e:
                return f"Invalid input: {e}"
        return groups_results

    def list_group_offsets(self, group_id, group_ids, topic_partitions=None, require_stable=False, request_timeout=10):
        """List committed offsets of consumer groups.
        Returns a dictionary with the group id as key and a list of `TopicPartition` as value
        (or the exception if the request for that group failed). The offset is the next message
        the group will consume.
        - ``group_ids`` (str or list(str)): Consumer group(s) to query.
        - ``topic_partitions`` (`TopicPartition` or list of `TopicPartition`): Only list these
            partitions. Default: `None` (all partitions with committed offsets).
        - ``require_stable`` (bool): Return only offsets of completed transactions. Default: `False`.
        - ``request_timeout`` (int): Maximum response time before timing out.
            Default: `10`.
        """
        if not isinstance(group_ids, list):
            group_ids = [group_ids]
        if isinstance(topic_partitions, TopicPartition):
            topic_partitions = [topic_partitions]

        # The confluent-kafka API supports only a single group per request.
        groups_results = {}
        for con_id in group_ids:
            request = [ConsumerGroupTopicPartitions(con_id, topic_partitions)]
            try:
                response = self.admin_clients[group_id].list_consumer_group_offsets(
                    request, require_stable=require_stable, request_timeout=request_timeout)
                groups_results[con_id] = response[con_id].result().topic_partitions
            except KafkaException as e:
                groups_results[con_id] = e
        return groups_results

    def alter_group_offsets(self, group_id, group_ids, topic_partitions, request_timeout=10):
        """Set the committed offsets of consumer groups, for example to reset a group to a
        given position between tests. Counterpart of `List Group Offsets`.
        Returns a dictionary with the group id as key and the list of altered `TopicPartition`
        as value (or the exception if the request for that group failed). A partition that
        could not be altered has its ``error`` attribute set.

        The group must have no active members: close its consumers first (`Close Consumer`),
        otherwise the broker rejects the request.
        - ``group_ids`` (str or list(str)): Consumer group(s) to alter.
        - ``topic_partitions`` (`TopicPartition` or list of `TopicPartition`): Partitions with
            the new offset, which is the next message the group will consume. The offset must
            be a real offset (`0` or higher), special offsets like `${OFFSET_BEGINNING}` are
            not accepted. Use `Get Watermark Offsets` to find the first or last offset.
        - ``request_timeout`` (int): Maximum response time before timing out.
            Default: `10`.
        """
        if not isinstance(group_ids, list):
            group_ids = [group_ids]
        if isinstance(topic_partitions, TopicPartition):
            topic_partitions = [topic_partitions]

        # The confluent-kafka API supports only a single group per request.
        groups_results = {}
        for con_id in group_ids:
            request = [ConsumerGroupTopicPartitions(con_id, topic_partitions)]
            try:
                response = self.admin_clients[group_id].alter_consumer_group_offsets(
                    request, request_timeout=request_timeout)
                groups_results[con_id] = response[con_id].result().topic_partitions
            except KafkaException as e:
                groups_results[con_id] = e
        return groups_results

    def delete_records(self, group_id, topic_partitions, request_timeout=10, operation_timeout=10):
        """Delete all records before the given offsets, for example to start a test with an
        empty topic without recreating it.
        Returns a dictionary with the `TopicPartition` as key and the result as value: an object
        whose ``low_watermark`` is the new first offset of the partition, or the exception if
        deleting from that partition failed. Look up a result with any `TopicPartition` of the
        same topic and partition, e.g. ``${result}[${tp}]``.
        - ``topic_partitions`` (`TopicPartition` or list of `TopicPartition`): Partitions with the
            offset before which all records are deleted (that offset itself is kept).
            Use `${OFFSET_END}` to delete all records of the partition.
        - ``request_timeout`` (float): Maximum response time before timing out.
            Default: `10`.
        - ``operation_timeout`` (float): How long the broker waits for the deletion to
            propagate in the cluster. `0` returns immediately. Default: `10`.
        """
        if isinstance(topic_partitions, TopicPartition):
            topic_partitions = [topic_partitions]

        fs = self.admin_clients[group_id].delete_records(
            topic_partitions, request_timeout=request_timeout, operation_timeout=operation_timeout)

        records_results = {}
        for topic_partition, f in fs.items():
            try:
                records_results[topic_partition] = f.result()
            except KafkaException as e:
                records_results[topic_partition] = e
        return records_results

    def delete_groups(self, group_id, group_ids, request_timeout=10):
        """Delete the given consumer groups.
        - ``group_ids`` (list(str)): List of group_ids which need to be deleted.
        - ``request_timeout`` (int): Maximum response time before timing out.
            Default: `10`.
        """
        response = self.admin_clients[group_id].delete_consumer_groups(group_ids, request_timeout=request_timeout)

        groups_results={}
        for con_id in group_ids:
            try:
                if response[con_id].exception() is None:
                    groups_results[con_id] = response[con_id].result()
                else:
                    groups_results[con_id] = response[con_id].exception()
            except KafkaException as e:
                return f"Failed to delete group {con_id}: {e}"
            except (TypeError, ValueError ) as e:
                return f"Invalid input: {e}"
        return groups_results

    def create_topics(self, group_id, new_topics, **kwargs):
        """Create one or more new topics and wait for each one to finish.
        - ``new_topics`` (list(NewTopic) or NewTopic): A list of specifications (NewTopic)
            or a single instance for the topics that should be created.
        """
        fs = None
        if isinstance(new_topics, list):
            fs = self.admin_clients[group_id].create_topics(new_topics, **kwargs)
        else:
            fs = self.admin_clients[group_id].create_topics([new_topics], **kwargs)

        topics_results={}
        for topic, f in fs.items():
            try:
                if f.exception() is None:
                    topics_results[topic] = f.result()
                else:
                    topics_results[topic] = f.exception()
            except KafkaException as e:
                return f"Failed to create topic {topic}: {e}"
            except (TypeError, ValueError ) as e:
                return f"Invalid input: {e}"
        return topics_results

    def delete_topics(self, group_id, topics, **kwargs):
        if isinstance(topics, str):
            topics = [topics]

        fs = self.admin_clients[group_id].delete_topics(topics, **kwargs)

        topics_results={}
        for topic, f in fs.items():
            try:
                if f.exception() is None:
                    topics_results[topic] = f.result()
                else:
                    topics_results[topic] = f.exception()
            except KafkaException as e:
                return f"Failed to delete topic {topic}: {e}"
            except (TypeError, ValueError ) as e:
                return f"Invalid input: {e}"
        return topics_results

    def create_partitions(self, group_id, new_partitions, **kwargs):
        """Create additional partitions for the given topics.
        - ``new_partitions``  (list(NewPartitions) or NewPartitions): New partitions to be created.
        """
        fs = None
        if isinstance(new_partitions, list):
            fs = self.admin_clients[group_id].create_partitions(new_partitions, **kwargs)
        else:
            fs = self.admin_clients[group_id].create_partitions([new_partitions], **kwargs)

        partitions_results={}
        for partition, f in fs.items():
            try:
                if f.exception() is None:
                    partitions_results[partition] = f.result()
                else:
                    partitions_results[partition] = f.exception()
            except KafkaException as e:
                return f"Failed to add partitions to topic {partition}: {e}"
            except (TypeError, ValueError ) as e:
                return f"Invalid input: {e}"
        return partitions_results

    def describe_configs(self, group_id, resources, **kwargs):
        """Get the configuration of the specified resources.
        - ``resources``  (list(ConfigResource) or ConfigResource): Resources to get the configuration for.
        """
        fs = None
        if isinstance(resources, list):
            fs = self.admin_clients[group_id].describe_configs(resources, **kwargs)
        else:
            fs = self.admin_clients[group_id].describe_configs([resources], **kwargs)

        config_results={}
        for config, f in fs.items():
            try:
                if f.exception() is None:
                    config_results[config.name] = f.result()
                else:
                    config_results[config.name] = f.exception()
            except KafkaException as e:
                return f"Failed to describe config {config.name}: {e}"
            except (TypeError, ValueError ) as e:
                return f"Invalid input: {e}"
        return config_results

    def describe_topics(self, group_id, topics, **kwargs):
        """Describe topics.
        - ``topics``  (list(str) or str): List of topic names or only topic name to describe.
        """
        if isinstance(topics, list):
            topics = TopicCollection(topics)
        else:
            topics = TopicCollection([topics])

        topics = self.admin_clients[group_id].describe_topics(topics, **kwargs)
        topics_results={}
        for topic, f in topics.items():
            try:
                if f.exception() is None:
                    topics_results[topic] = f.result()
                else:
                    topics_results[topic] = f.exception()
            except KafkaException as e:
                return f"Failed to describe topic {topic.name}: {e}"
            except (TypeError, ValueError ) as e:
                return f"Invalid input: {e}"
        return topics_results

    def describe_cluster(self, group_id, **kwargs):
        """Describe cluster.
        """
        cluster = self.admin_clients[group_id].describe_cluster(**kwargs)
        try:
            if cluster.exception() is None:
                cluster = cluster.result()
            else:
                cluster = cluster.exception()
        except KafkaException as e:
            return f"Failed to describe cluster: {e}"
        except (TypeError, ValueError ) as e:
            return f"Invalid input: {e}"
        return cluster

    def alter_configs(self, group_id, resources, **kwargs):
        """Update configuration properties for the specified resources.
        - ``resources``  (list(ConfigResource) or ConfigResource): Resources to update configuration of.
        """
        fs = None
        if isinstance(resources, list):
            fs = self.admin_clients[group_id].alter_configs(resources, **kwargs)
        else:
            fs = self.admin_clients[group_id].alter_configs([resources], **kwargs)

        config_results={}
        for config, f in fs.items():
            try:
                if f.exception() is None:
                    config_results[config.name] = f.result()
                else:
                    config_results[config.name] = f.exception()
            except KafkaException as e:
                return f"Failed to alter config {config.name}: {e}"
            except (TypeError, ValueError ) as e:
                return f"Invalid input: {e}"
        return config_results