# מקורות רשמיים להרצאה ולמעבדות

החומרים נבדקו מול תיעוד Apache Flink, Apache Kafka ו־Confluent ב־28 בנובמבר 2026. ההסברים, הנתונים המדומים והתרגיל הם עיבוד הוראתי מקורי; אין כאן העתקה של תמליל הקורס.

מקור הבקשה הוא שיעור Stream Processing בקורס Confluent. הרחבנו אותו באמצעות התיעוד הרשמי כדי להסביר זמן אירוע, חלונות, מצב, התאוששות, תפעול ושני מסלולי הרצה.

- [Course entry point](https://developer.confluent.io/courses/apache-flink/stream-processing/)
- [Current GA regional SQL REST API](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/flink-rest-api.html)
- [Create statement API schema](https://docs.confluent.io/cloud/current/ccloud/create-sqlv-1-statement/)
- [רשימת Statements וסינון לפי Compute Pool](https://docs.confluent.io/cloud/current/ccloud/list-sqlv-1-statements/)
- [Paginated result API schema](https://docs.confluent.io/cloud/current/ccloud/get-sqlv-1-statement-result/)
- [Compute pools discovery](https://docs.confluent.io/cloud/current/ccloud/list-fcpm-v-2-compute-pools/)
- [CREATE TABLE, partitions, watermarks, idleness, formats](https://docs.confluent.io/cloud/current/flink/reference/statements/create-table.html)
- [Statement property for deterministic idleness](https://docs.confluent.io/cloud/current/flink/reference/statements/set.html)
- [Window TVFs](https://docs.confluent.io/cloud/current/flink/reference/queries/window-tvf.html)
- [Window final results](https://docs.confluent.io/cloud/current/flink/reference/queries/window-aggregation.html)
- [Event time and watermarks](https://docs.confluent.io/cloud/current/flink/concepts/timely-stream-processing.html)
- [Late source policy](https://docs.confluent.io/cloud/current/flink/how-to-guides/handle-late-arriving-data.html)
- [Bounded INSERT VALUES](https://docs.confluent.io/cloud/current/flink/reference/queries/insert-values.html)
- [Cloud delivery and transaction visibility](https://docs.confluent.io/cloud/current/flink/concepts/delivery-guarantees.html)
- [Cloud and OSS differences](https://docs.confluent.io/cloud/current/flink/concepts/comparison-with-apache-flink.html)
- [State and fault tolerance](https://nightlies.apache.org/flink/flink-docs-stable/docs/learn-flink/fault_tolerance/)
- [Checkpoints versus savepoints](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/checkpoints_vs_savepoints/)
- [Flink RBAC](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/flink-rbac.html)

## מקורות משלימים

- [Flink SQL בקורס Confluent](https://developer.confluent.io/courses/apache-flink/flink-sql/)
- [Runtime בקורס Confluent](https://developer.confluent.io/courses/apache-flink/runtime/)
- [State בקורס Confluent](https://developer.confluent.io/courses/apache-flink/stateful-stream-processing/)
- [Checkpoints בקורס Confluent](https://developer.confluent.io/courses/apache-flink/checkpoints/)
- [Flink 2.3 — Kafka SQL connector](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/kafka/)
- [Flink 2.3 — SQL Gateway REST](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/sql/interfaces/sql-gateway/rest/)
- [Flink 2.3 — Docker](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/standalone/docker/)
- [Flink 2.3 — Java](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/java_compatibility/)
- [Flink — ארכיטקטורה](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/flink-architecture/)
- [Flink — טבלאות דינמיות](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/table/concepts/dynamic_tables/)
- [Flink 2.3 — Backpressure](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/monitoring/back_pressure/)
- [Kafka Docker](https://kafka.apache.org/41/getting-started/docker/)
- [יצירת מפתח Flink](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/generate-api-key-for-flink.html)
- [UV — התקנה](https://docs.astral.sh/uv/getting-started/installation/)

## שימוש במקורות

במצגת נשמרו כתובות המקורות בהערות השקפים הרלוונטיים. תיעוד גרסאות Docker והבדיקה בפועל נמצא ב־DOCKER_VALIDATION_HE.md. התיעוד המקושר של Cloud עשוי להתעדכן; קוד העזר משתמש בממשק SQL v1 שאומת בעת ההכנה.
