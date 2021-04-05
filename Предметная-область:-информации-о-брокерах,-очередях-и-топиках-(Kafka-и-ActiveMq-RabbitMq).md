## Назначение приложения

1. Мониторинг состояния брокеров сообщений (конфигурация сохраняется в БД)
2. Возможность отправки сообщения в брокер (в данном случае приложение может выступать publisher-ом)
3. Возможность чтения сообщений очереди (как с удалением, так и без)
4. Чтение сообщений очереди

## Сущности RabbitMq

- queue (очереди)
- exchange (точки обмена, в зависимости от типа может быть direct - в определенную очередь или fanout=широковещательное сообщение для всех очередей) промежуточное звено между сервисом и очередью

## Сущности Kafka

- topic (тема)
- partition (разделы темы)
- offset (смещение раздела данных)

## Что и как должна содержать модель данных

Для ответа на этот вопрос рассмотрим назначение приложения.
1. Мониторинг состояния брокера сообщений:
   * Статистика по брокеру - наличие очередей, точек обмена, тем, разделов и т.п. (их название, количество, какие-то общие параметры (обладают ли памятью и т.п.). Здесь для сбора статистики нам потребуется подключаться к брокерам.

   Для решения этой задачи нам потребуется:
       - сохранять в БД информацию о брокерах **и для ActiveMq, и для Kafka потребуется пара _ip_ адрес + _порт_** также здесь потребуется какое-то 
         собственное название брокера (name) и развернутое описание для чего используется брокер (description) и ссылку на таблицу с учетными данными
       - информация об используемых учетных записях - **таблица с креденшиалами** (и логин и пароль должны храниться в зашифрованном виде), в таблице 
         брокеров необходимо создать ссылку на таблицу креденшиалов (пока реализуем самый простой вариант только **_юзернэйм + пароль_**)
   
   Все остальное нет смысла хранить в БД (топики, названия и характеристики очередей).

2. Для решения задачи 2 нам потребуется хранить дату отправки сообщения и тело сообщения (само сообщение должно храниться в виде файла на диске, а в БД лежать путь к файлу) + время отправки и идентификатор брокера (foreign_key)

3. Для решения задачи 3 не требуется каких-то доп. изменений в БД

4. Для решения задачи 4 не требуется каких-то доп. изменений в БД

## Программное управление Kafka
- соединение с Kafka (https://stackoverflow.com/questions/24902301/how-to-get-topic-list-from-kafka-server-in-java)

Получение списка топиков через Consumer

```java
Map<String, List<PartitionInfo> > topics;

Properties props = new Properties();
props.put("bootstrap.servers", "1.2.3.4:9092");
props.put("group.id", "test-consumer-group");
props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

KafkaConsumer<String, String> consumer = new KafkaConsumer<String, String>(props);
topics = consumer.listTopics();
consumer.close();
```

Получение списка топиков через ZooKeeper:
```java
ZkClient zkClient = new ZkClient("zkHost:zkPort");
List<String> topics = JavaConversions.asJavaList(ZkUtils.getAllTopics(zkClient));
```

* Аутентификация в kafka: (https://developer.ibm.com/components/kafka/tutorials/kafka-authn-authz/)

## Ресурсы

- Kafka - https://coderlessons.com/tutorials/bolshie-dannye-i-analitika/vyuchit-apache-kafka/apache-kafka-kratkoe-rukovodstvo

