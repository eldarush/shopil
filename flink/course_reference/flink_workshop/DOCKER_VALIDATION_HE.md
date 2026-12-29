# מעבדת Docker — גרסאות ובדיקת תקינות

## מה נבדק בפועל

בתאריך 28 בנובמבר 2026 הורצו Apache Flink **2.3.0**, מחבר Kafka SQL **5.1.0-2.3**, ‏SQL Gateway ו־Apache Kafka **4.1.2** כתהליכי Java אמיתיים. קובץ העזר שסופק, אותה סכמת SQL ואותו `input/events.csv` שימשו לבדיקה. סביבת Python נוצרה באמצעות UV עם **Python 3.13.12**.

| בדיקה | תוצאה שנצפתה |
|---|---|
| חיבור ל־Gateway, ל־JobManager ול־Kafka | הצליח; TaskManager אחד ושני slots |
| יצירת מקור, יעד ומשימת INSERT רציפה | הצליחה; המשימה הייתה RUNNING |
| שלב A לאחר checkpoint עם offset 6 | אין שורות בחלון שטרם נסגר |
| שלב B | enwiki: 2, hewiki: 2 בחלון הראשון |
| שלב LATE לאחר אימות הפלט הראשון | e08 נמצא במקור; הספירה בחלון הסגור לא השתנתה |
| שלב C | enwiki: 3, hewiki: 1 בחלון השני |
| השוואה לקובץ הציפיות | כל ארבע שורות הפלט תואמות |
| מדדי runtime | נקראו 61 מדדים מן המשימה הפעילה |
| ניקוי | המשימה בוטלה, ה־session נסגר ושני topics הריצה נמחקו |

מזהה המשימה בבדיקת האינטגרציה: `1fb107b51ca73b0841d36ff26e751bec`.

## גבולות הבדיקה

בסביבת ההכנה לא היה Docker daemon, ולכן **Docker Compose ו־Docker Desktop ב־Windows לא הופעלו בפועל**. הבדיקה האמיתית בוצעה באמצעות ההפצות הרשמיות של Flink ו־Kafka, עם Java **21.0.13.1** הזמין בסביבה. קובץ Docker מצמיד את Flink ל־**Java 17**, הגרסה המומלצת בתיעוד. יש להבחין בין אימות מנוע Flink, ה־SQL, Kafka וקוד העזר, שהושלם, לבין בדיקת ההקמה ב־Docker Desktop, שנותרה לביצוע במחשב המשתמש.

נבדקו גם מבנה המחברת, תחביר כל תאי Python ומבנה YAML. תאי המקורות וההמחשה הופעלו ונבדקו. תוצאות זמן הריצה אינן ממולאות במחברת מראש; הן יופקו בזמן ההרצה במחשב המשתמש.

## תיקונים שעלו מן ההרצה האמיתית

1. בעת הקמת broker חדש, coordinator של קבוצת צרכנים עלול עדיין לא להיות מוכן. הוספה המתנה חוזרת ממוקדת לשגיאות זמניות בעת בדיקת offset שנשמר ב־checkpoint.
2. `event_time` ההיסטורי נשאר בתוך ה־JSON. חותמת הזמן של רשומת Kafka נשארת זמן השליחה הנוכחי. העתקת ינואר 2026 אל metadata של Kafka גרמה בפועל למחיקת מקטעים לפי retention; התיקון מונע זאת בלי לשנות את לוגיקת זמן האירוע של Flink.
3. ה־volume של Kafka ממופה אל `/var/lib/kafka/data`, הנתיב שה־image הרשמי מכין עם בעלות מתאימה למשתמש השירות.

## גרסאות ומקורות רשמיים

שני tags של images נבדקו מול Docker Registry, וה־digests שלהם מוצמדים בקבצים. שניהם כוללים Linux amd64 ו־arm64.

| רכיב | גרסה / מזהה |
|---|---|
| Flink image | `apache/flink:2.3.0-scala_2.12-java17` |
| Flink image digest | `sha256:3a632e5b261bd3bc706d355ba3cfef1dd114d1a3474422d7a31408594278659c` |
| Kafka image | `apache/kafka:4.1.2` |
| Kafka image digest | `sha256:5cc2a2fd93fa2687b44015eee04fb2c3edd9e526bd64bf8bec5ff1e268772e0e` |
| Kafka SQL connector | `flink-sql-connector-kafka-5.1.0-2.3.jar` |
| Connector SHA-256 | `08630bfc4bf1e82cf8d65fbdb04a97967216fc44acd4215708f9a5256fd2928a` |

- [Apache Flink — הורדות ותאימות מחברים](https://flink.apache.org/downloads/)
- [Apache Flink 2.3 — Kafka SQL connector](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/kafka/)
- [Apache Flink 2.3 — SQL Gateway REST](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/sql/interfaces/sql-gateway/rest/)
- [Apache Flink 2.3 — Docker](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/standalone/docker/)
- [Apache Flink 2.3 — תאימות Java](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/java_compatibility/)
- [Apache Kafka — Docker 4.1.2](https://kafka.apache.org/41/getting-started/docker/)
- [ה־Dockerfile הרשמי של Kafka 4.1.2](https://github.com/apache/kafka/blob/4.1.2/docker/jvm/Dockerfile)
- [JAR של המחבר ב־Maven Central](https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar)

אין בסדנה מפתחות ענן. השירותים המקומיים מפורסמים רק ל־loopback. הניקוי אינו מפעיל `docker system prune` ואינו מוחק תיקיות input או Output.
