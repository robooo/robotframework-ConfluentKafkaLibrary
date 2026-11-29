# Robot Framework - ConfluentKafkaLibrary

ConfluentKafkaLibrary library is a wrapper for the [confluent-kafka-python](https://github.com/confluentinc/confluent-kafka-python).

## Versioning

Since `2026.11.0`, ConfluentKafkaLibrary uses its own date-based version (`YEAR.MONTH.PATCH`). It used to match confluent-kafka-python 1:1 (`X.Y.Z.postN`), but the library now works with a range of confluent-kafka-python versions, so a matching version number would be misleading.

The supported confluent-kafka-python range is in the package requirements and tested in CI (the minimum and the latest version, weekly). pip installs the newest version in that range; pin `confluent-kafka` in your own requirements if you need a specific one.

| ConfluentKafkaLibrary | confluent-kafka-python | Python |
|---|---|---|
| 2026.11.1 | >= 2.16.1, < 3 | >= 3.9 |
| 2026.11.0 | >= 2.16.1, < 3 | >= 3.8 |
| 2.16.1.post2, 2.16.1.post3 | >= 2.16.1, < 3 | >= 3.8 |
| X.Y.Z.postN (up to 2.16.1.post1) | == X.Y.Z | |

## Documentation

The keyword documentation for ConfluentKafkaLibrary can be found [here](https://robooo.github.io/robotframework-ConfluentKafkaLibrary/)

To generate the documentation, use the following command:

```
python -m robot.libdoc -f html src/ConfluentKafkaLibrary docs/index.html
```

## Installation

To install the library, run the following command:

```
pip install robotframework-confluentkafkalibrary
```

Extra packages:
* `[avro]` = `['fastavro >= 1.5.4, < 2', 'avro >= 1.11.1, < 2']`
* `[json]` = `['jsonschema >= 4.18.0', 'orjson >= 3.10']`
* `[protobuf]` = `['protobuf >= 4.22.0', 'googleapis-common-protos >= 1.66.0']`
* `[schemaregistry]` = `['httpx2 >= 2.0' (Python >= 3.10) or 'httpx >= 0.26', 'cachetools >= 5.5.0', 'attrs >= 24.3.0', 'certifi >= 2026.10.19', 'authlib >= 1.8.0' (Python >= 3.10) or 'authlib >= 1.0.0']`

* To install all dependencies use `[all]` extension like:

```
pip install robotframework-confluentkafkalibrary[all]
```

## Usage

In most cases, you can refer to the [confluent-kafka-python documentation](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html) for guidance. Every keyword in ConfluentKafkaLibrary is designed to match the corresponding Python functions. If you are unsure about the pre-configured keywords, please visit the  [robotframework-ConfluentKafkaLibrary documentation](https://robooo.github.io/robotframework-ConfluentKafkaLibrary/). The Kafka team maintains the up-to-date documentation for configuration properties and their values [here](https://github.com/edenhill/librdkafka/blob/master/CONFIGURATION.md).

* You can find basic usage examples in the [./examples/test.robot](./examples/test.robot)
* For more complex examples, such as handling byte data from a topic, using multiple consumers, or running threaded avro consumers, please refer to the [documentation](https://robooo.github.io/robotframework-ConfluentKafkaLibrary/#Examples).

## Testing

* The library is tested using black-box tests written in Robot Framework.
  * You can find the test files in the [examples/ directory](./examples) directory.
* For testing, a dockerized enterprise Kafka platform with schema registry support and REST proxy is used. The platform is deployed and tested for each pull request and merge to the master branch.
  * See [docker-compose.yml](./examples/docker-compose.yml) file with the necessary configuration.
* Tests are divided into the following files:
  * test.robot - Basic tests to verify functionality of the Consumer and Producer.
  * test_adminclient.robot - Verifications of admin client functionality.
  * test_avro.robot - Verifications of avro and serializers functionality.
* Not executable example of oauth usage can be found [here](https://github.com/robooo/robotframework-ConfluentKafkaLibrary/blob/master/examples/test_oauth.robot#L14)
  * Update of deployment https://github.com/robooo/robotframework-ConfluentKafkaLibrary/issues/21 is required.
* The core testing logic involves producing data to Kafka, connecting one consumer in a thread, and working with the results in specific test cases.

## Known Limitations:
* Unable to install robotframework-confluentkafkalibrary on Amazon EC2 graviton instance type
  * see the [steps to resolve](https://github.com/robooo/robotframework-ConfluentKafkaLibrary/issues/33#issuecomment-1464644752)
