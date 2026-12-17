from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("werker", "0007_alter_dbtaskresult_options_and_more"),
    ]

    operations = [
        migrations.AlterField(
            model_name="dbtaskresult",
            name="delivery_guarantee",
            field=models.CharField(
                choices=[
                    ("AT_LEAST_ONCE", "At least once"),
                    ("AT_MOST_ONCE", "At most once"),
                ],
                default="AT_MOST_ONCE",
                max_length=20,
            ),
        ),
    ]
