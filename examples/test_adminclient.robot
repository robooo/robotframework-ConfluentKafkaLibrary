*** Settings ***
Library  ConfluentKafkaLibrary
Library  Collections


*** Test Cases ***
AdminClient Topic Creation
    ${topic_names}=  Create List  admintesting1  admintesting2  admintesting3
    ${topics}=  Create List
    FOR  ${topic}  IN  @{topic_names}
      ${topic}=  New Topic  ${topic}  num_partitions=${1}  replication_factor=${1}
      Append To List  ${topics}  ${topic}
    END

    ${admin_client_id}=  Create Admin Client
    ${results}=  Create Topics  group_id=${admin_client_id}  new_topics=${topics}
    Log  ${results}
    ${topics}=  List Topics  ${admin_client_id}
    FOR  ${topic}  IN  @{topic_names}
      List Should Contain Value  ${topics}  ${topic}
    END
    ${topics}=  List Topics  ${admin_client_id}  topic=admintesting1
    ${listed}=  Get Dictionary Keys  ${topics}
    ${expected}=  Create List  admintesting1
    Lists Should Be Equal  ${expected}  ${listed}
    [Teardown]  Delete Topics  ${admin_client_id}  ${topic_names}

AdminClient List Consumer Groups
    ${producer_group_id}=  Create Producer
    Produce  ${producer_group_id}  topic=adminlisttest  value=Hello  partition=${0}
    Wait Until Keyword Succeeds  10x  0.5s  All Messages Are Delivered  ${producer_group_id}

    ${group_id}=  Create Consumer  auto_offset_reset=earliest
    Subscribe Topic    ${group_id}    topics=adminlisttest
    Sleep  2s  # Wait for subscription

    ${admin_client_id}=  Create Admin Client
    ${states}=  Create List  ${CONSUMER_GROUP_STATE_STABLE}
    ${types}=  Create List  ${CONSUMER_GROUP_TYPE_CLASSIC}
    ${groups}=  List Groups  ${admin_client_id}  states=${states}  types=${types}
    Log  ${groups}
    Log  ${groups.valid}
    FOR  ${group}  IN  @{groups.valid}
      Log  ${group.group_id}
      IF  "${group_id}" == "${group.group_id}"
        Log  ${group.group_id}
        Log  ${group.state}
        Log  ${group.type}
        Pass Execution  "Consumer found in list"
      END
    END
    Fail
    [Teardown]  Basic Teardown  ${group_id}

AdminClient Describe Consumer Groups
    [Documentation]  Finish the test with memebers + verification
    ${producer_group_id}=  Create Producer
    Produce  ${producer_group_id}  topic=admindescribetest value=Hello  partition=${0}
    Wait Until Keyword Succeeds  10x  0.5s  All Messages Are Delivered  ${producer_group_id}

    ${group_id}=  Create Consumer  auto_offset_reset=earliest
    Subscribe Topic    ${group_id}    topics=admindescribetest
    Sleep  2s  # Wait for subscription
    ${group2_id}=  Create Consumer  auto_offset_reset=earliest
    Subscribe Topic    ${group2_id}    topics=admindescribetest
    Sleep  2s  # Wait for subscription
    ${groups}=  Create List  ${group_id}  ${group2_id}

    ${admin_client_id}=  Create Admin Client
    ${described_groups}=  Describe Groups  ${admin_client_id}  group_ids=${groups}
    Log  ${described_groups}

    FOR  ${member}  IN  @{described_groups["${group_id}"].members}
        Log    ${member}
    END
    Log  ${described_groups["${group_id}"].state}
    Log  ${described_groups["${group2_id}"].state}

    [Teardown]  Run Keywords  Basic Teardown  ${group_id}  AND
                ...  Basic Teardown  ${group2_id}

AdminClient List Group Offsets
    # Checks from outside which messages a consumer group has consumed (committed).
    ${topic}=  Evaluate  'admin-offsets-' + str(uuid.uuid4())  modules=uuid
    ${producer_id}=  Create Producer
    FOR  ${value}  IN  first  second
      Produce  ${producer_id}  topic=${topic}  value=${value}  partition=${0}
    END
    Wait Until Keyword Succeeds  10x  0.5s  All Messages Are Delivered  ${producer_id}
    ${group_id}=  Create Consumer  auto_offset_reset=earliest  enable_auto_commit=${False}
    Subscribe Topic  ${group_id}  topics=${topic}
    ${messages}=  Poll  group_id=${group_id}  max_records=2
    Commit  ${group_id}

    ${admin_client_id}=  Create Admin Client
    ${offsets}=  List Group Offsets  ${admin_client_id}  ${group_id}
    ${partitions}=  Set Variable  ${offsets}[${group_id}]
    Length Should Be  ${partitions}  1
    Should Be Equal  ${partitions[0].topic}  ${topic}
    Should Be Equal As Integers  ${partitions[0].offset}  2

    ${tp}=  Create Topic Partition  ${topic}  ${0}
    ${offsets}=  List Group Offsets  ${admin_client_id}  ${group_id}  topic_partitions=${tp}
    ${partitions}=  Set Variable  ${offsets}[${group_id}]
    Should Be Equal As Integers  ${partitions[0].offset}  2
    [Teardown]  Run Keywords  Basic Teardown  ${group_id}  AND
                ...  Close Admin Client  ${admin_client_id}  AND
                ...  Close Producer  ${producer_id}

AdminClient Alter Group Offsets
    # Rewinds a consumer group, so it consumes the last two messages again.
    ${topic}=  Evaluate  'admin-alter-offsets-' + str(uuid.uuid4())  modules=uuid
    ${producer_id}=  Create Producer
    FOR  ${value}  IN  first  second  third
      Produce  ${producer_id}  topic=${topic}  value=${value}  partition=${0}
    END
    Wait Until Keyword Succeeds  10x  0.5s  All Messages Are Delivered  ${producer_id}
    ${group_id}=  Create Consumer  auto_offset_reset=earliest  enable_auto_commit=${False}
    Subscribe Topic  ${group_id}  topics=${topic}
    ${messages}=  Poll  group_id=${group_id}  max_records=3
    Length Should Be  ${messages}  3
    Commit  ${group_id}
    # Offsets can only be altered while the group has no active members.
    Unsubscribe  ${group_id}
    Close Consumer  ${group_id}

    ${admin_client_id}=  Create Admin Client
    ${tp}=  Create Topic Partition  ${topic}  ${0}  ${1}
    ${result}=  Alter Group Offsets  ${admin_client_id}  ${group_id}  ${tp}
    ${partitions}=  Set Variable  ${result}[${group_id}]
    Length Should Be  ${partitions}  1
    Should Be Equal  ${partitions[0].error}  ${None}
    Should Be Equal As Integers  ${partitions[0].offset}  1
    ${offsets}=  List Group Offsets  ${admin_client_id}  ${group_id}
    ${partitions}=  Set Variable  ${offsets}[${group_id}]
    Should Be Equal As Integers  ${partitions[0].offset}  1

    ${group_id}=  Create Consumer  group_id=${group_id}  auto_offset_reset=earliest  enable_auto_commit=${False}
    Subscribe Topic  ${group_id}  topics=${topic}
    ${messages}=  Poll  group_id=${group_id}  max_records=2  decode_format=utf8
    ${expected}=  Create List  second  third
    Lists Should Be Equal  ${expected}  ${messages}
    [Teardown]  Run Keywords  Basic Teardown  ${group_id}  AND
                ...  Close Admin Client  ${admin_client_id}  AND
                ...  Close Producer  ${producer_id}

AdminClient Delete Records
    # Empties a topic without recreating it: all records before the given offset are deleted.
    ${topic}=  Evaluate  'admin-delete-records-' + str(uuid.uuid4())  modules=uuid
    ${producer_id}=  Create Producer
    FOR  ${value}  IN  first  second  third
      Produce  ${producer_id}  topic=${topic}  value=${value}  partition=${0}
    END
    Wait Until Keyword Succeeds  10x  0.5s  All Messages Are Delivered  ${producer_id}
    ${admin_client_id}=  Create Admin Client
    ${consumer_id}=  Create Consumer

    ${tp}=  Create Topic Partition  ${topic}  ${0}  ${2}
    ${result}=  Delete Records  ${admin_client_id}  ${tp}
    ${deleted}=  Set Variable  ${result}[${tp}]
    Should Be Equal As Integers  ${deleted.low_watermark}  2
    ${watermarks}=  Get Watermark Offsets  ${consumer_id}  ${tp}  timeout=${10}
    Should Be Equal As Integers  ${watermarks[0]}  2
    Should Be Equal As Integers  ${watermarks[1]}  3

    ${tp}=  Create Topic Partition  ${topic}  ${0}  ${OFFSET_END}
    ${result}=  Delete Records  ${admin_client_id}  ${tp}
    ${deleted}=  Set Variable  ${result}[${tp}]
    Should Be Equal As Integers  ${deleted.low_watermark}  3
    ${watermarks}=  Get Watermark Offsets  ${consumer_id}  ${tp}  timeout=${10}
    Should Be Equal As Integers  ${watermarks[0]}  3
    Should Be Equal As Integers  ${watermarks[1]}  3
    [Teardown]  Run Keywords  Close Consumer  ${consumer_id}  AND
                ...  Close Producer  ${producer_id}  AND
                ...  Delete Topics  ${admin_client_id}  ${topic}  AND
                ...  Close Admin Client  ${admin_client_id}

AdminClient Delete Consumer Groups
    ${producer_group_id}=  Create Producer
    Produce  ${producer_group_id}  topic=admindeltest  value=Hello  partition=${0}
    Wait Until Keyword Succeeds  10x  0.5s  All Messages Are Delivered  ${producer_group_id}

    ${group_id}=  Create Consumer  auto_offset_reset=earliest
    Subscribe Topic    ${group_id}    topics=admindeltest
    Sleep  2s  # Wait for subscription
    ${group2_id}=  Create Consumer  auto_offset_reset=earliest
    Subscribe Topic    ${group2_id}    topics=admindeltest
    Sleep  2s  # Wait for subscription
    ${groups}=  Create List  ${group2_id}
    ${messages}=  Poll  group_id=${group2_id}  max_records=5
    Sleep  1s
    Unsubscribe  ${group2_id}
    Close Consumer  ${group2_id}

    ${admin_client_id}=  Create Admin Client
    ${deletion}=  Delete Groups  ${admin_client_id}  group_ids=${groups}
    Should Be Equal  ${deletion["${group2_id}"]}  ${None}

    ${current_groups}=  List Groups  ${admin_client_id}
    Log  ${current_groups.valid}
    FOR  ${group}  IN  @{current_groups.valid}
      Log  ${group.group_id}
      IF  "${group_id}" == "${group.group_id}"
        Log  ${group.group_id}
        Log  ${group.state}
        Log  "Consumer found in list"
      END
      IF  "${group2_id}" == "${group.group_id}"
          Log  ${group.group_id}
          Log  ${group.state}
          Fail  "Group 1 consumer was not removed!"
      END
    END
    [Teardown]  Basic Teardown  ${group_id}

AdminClient New Partitions
    ${topic_name}=  Set Variable  admin_testing_partition
    ${topic}=  New Topic  ${topic_name}  num_partitions=${1}  replication_factor=${1}
    ${admin_client_id}=  Create Admin Client
    Create Topics  group_id=${admin_client_id}  new_topics=${topic}

    ${new_parts}=  New Partitions  ${topic_name}  new_total_count=${2}
    ${resp}=  Create Partitions  group_id=${admin_client_id}  new_partitions=${new_parts}
    Log  ${resp}
    [Teardown]  Delete Topics  ${admin_client_id}  ${topic_name}

AdminClient Describe Configs
    ${resource}=  Config Resource  ${ADMIN_RESOURCE_BROKER}  1
    Log  ${resource.name}
    ${admin_client_id}=  Create Admin Client
    ${config}=  Describe Configs  ${admin_client_id}  ${resource}
    Log  ${config}

    Should Not Be Empty  ${config}
    ${name}=  Set Variable  ${config["${resource.name}"]['offsets.commit.timeout.ms'].name}
    ${value}=  Set Variable  ${config["${resource.name}"]['offsets.commit.timeout.ms'].value}
    Should Be Equal As Strings  ${name}  offsets.commit.timeout.ms
    Should Be Equal As Integers  ${value}  ${5000}

AdminClient Alter Configs
    ${data}=  Create Dictionary  log.retention.ms=${54321}  # DotDict
    ${data}=  Convert To Dictionary  ${data}                # dict
    ${resource}=  Config Resource  ${ADMIN_RESOURCE_BROKER}  1  set_config=${data}
    ${admin_client_id}=  Create Admin Client

    ${resp}=  Alter Configs  ${admin_client_id}  ${resource}
    Log  ${resp}
    Sleep  1s
    ${config}=  Describe Configs  ${admin_client_id}  ${resource}
    Should Be Equal As Integers  ${54321}  ${config["${resource.name}"]['log.retention.ms'].value}

AdminClient Describe Topics
    ${topic_names}=  Create List  admintesting1  admintesting2  admintesting3
    ${topics}=  Create List
    FOR  ${topic}  IN  @{topic_names}
      ${topic}=  New Topic  ${topic}  num_partitions=${1}  replication_factor=${1}
      Append To List  ${topics}  ${topic}
    END

    ${admin_client_id}=  Create Admin Client
    ${results}=  Create Topics  group_id=${admin_client_id}  new_topics=${topics}
    Log  ${results}

    ${results}=  Describe Topics  ${admin_client_id}  ${topic_names}
    Log  ${results}
    FOR  ${topic}  IN  @{topic_names}
      ${status}=  Evaluate  len("${results["${topic}"].topic_id}") > 0
      Should Be True  ${status}
    END
    [Teardown]  Delete Topics  ${admin_client_id}  ${topic_names}

AdminClient Describe Cluster
    ${admin_client_id}=  Create Admin Client
    ${cluster}=  Describe Cluster  ${admin_client_id}
    Should Not Be Empty  ${cluster.cluster_id}

Get Cluster Id From All Client Types
    ${admin_client_id}=  Create Admin Client
    ${producer_id}=  Create Producer
    ${consumer_id}=  Create Consumer
    ${cluster}=  Describe Cluster  ${admin_client_id}
    FOR  ${client_id}  IN  ${admin_client_id}  ${producer_id}  ${consumer_id}
      ${cluster_id}=  Get Cluster Id  ${client_id}
      Should Be Equal  ${cluster.cluster_id}  ${cluster_id}
    END
    [Teardown]  Run Keywords  Close Consumer  ${consumer_id}  AND
    ...  Close Producer  ${producer_id}  AND
    ...  Close Admin Client  ${admin_client_id}

AdminClient Close
    ${admin_client_id}=  Create Admin Client
    ${topics}=  List Topics  ${admin_client_id}
    Should Not Be Empty  ${topics}
    Close Admin Client  ${admin_client_id}
    Run Keyword And Expect Error  ValueError: *  List Topics  ${admin_client_id}
    Run Keyword And Expect Error  ValueError: Admin client with group_id '${admin_client_id}' does not exist!
    ...  Close Admin Client  ${admin_client_id}

*** Keywords ***
All Messages Are Delivered
    [Arguments]  ${producer_id}
    ${count}=  Flush  ${producer_id}
    Log  Reaming messages to be delivered: ${count}
    Should Be Equal As Integers  ${count}  0

Basic Teardown
    [Arguments]  ${group_id}
    Unsubscribe  ${group_id}
    Close Consumer  ${group_id}
    ${groups}=  Create List  ${group_id}
    ${admin_client_id}=  Create Admin Client
    Delete Groups  ${admin_client_id}  group_ids=${groups}
