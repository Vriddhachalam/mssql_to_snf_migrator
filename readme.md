
---

## ❄️ The SQL Server to Snowflake Data Mover (PyQt Desktop App!)

Hey there! This is a cool, easy-to-use desktop app we built using PyQt and Pandas. Its main job? To move huge amounts of data super-fast from your SQL Server right into Snowflake. You've got options too—we support in-memory moves, CSV files, and even the super-fast Parquet method, all wrapped up in a friendly GUI!

### ✨ What It Can Do!
* Sweet Desktop Look: It's got a nice, simple PyQt GUI. Setting up connections and starting jobs is a breeze.

* Move Data Your Way: You can pick from three awesome methods depending on how much data you've got:

    *  In-Memory (Pandas): Great for quick runs or smaller stuff.

    * CSV Staging: Solid if you have medium-sized data and want to use cloud staging.

    * Parquet Power: This is the big gun! Super fast and optimized for moving giant datasets.

* No More Crashing: We added Chunking! You can split your data move by how many rows or how many megabytes are in each batch. No more running out of memory!

* Secure Logins? You Bet!

    * Snowflake: You can use SSO (Single Sign-On). Just log in through your browser—easy peasy.

    * SQL Server: It handles Windows Authentication like a champ, so it works smoothly on your network.

* Super Easy Setup: All your passwords, server names, and settings are loaded straight from a tiny little .env file. No messy code edits!

### 🛠️ What You'll Need

* Python 3.12.7 (That's the version we built it on!)

* You'll need access to your SQL Server database.

* A Snowflake account, of course, with permission to use a warehouse, database, and schema

### 🚀 Let's Get It Running!

* Grab the latest **MSSQL_to_SNF.exe** from [HERE](https://drive.google.com/file/d/1Es_epjnQITX8v3wVv7GBPv9PHdUQqNlF/view?usp=sharing).

### 💻 Development
Follow these quick steps:

1. Grab the Code:
```bash
git clone [your-repo-link]
cd sql-to-snowflake-migrator
```


2. Set Up Your Environment (Smart Idea!):
It's best to use a virtual environment so things don't get messy with your other Python projects.

```bash
python -m venv venv
source venv/bin/activate  # For Mac/Linux users
# venv\Scripts\activate   # For Windows users
```


3.Install the Libraries:
All the necessary parts—like the Snowflake connector, Pandas, and PyQt6—are listed in requirements.txt.
```bash
pip install -r requirements.txt
```


#### ⚙️ Getting Your Settings Right
This app is designed to load everything it needs (passwords, server names, job details) from one place: the environment file right in the root folder.

##### ⚠️ Heads Up: The `.env` File!
Seriously, this part is important! Take the `sample.env` file, rename it to just `.env`, and fill in all your info.


#### 🏃 Time to Run It!

```bash
python main.py
```
## 🔨 Exporting the Executable (Developer Instructions)

```bash
pyinstaller --onefile --noconsole --icon=app.ico main.py
```
The final **main.exe** will be located in the newly created /dist folder.

<p align="center">
  <img src="./img/demo_1.png" alt="screens" width="738">
</p>
<p align="center">
  <img src="./img/demo_2.png" alt="screens" width="738">
</p>
<p align="center">
  <img src="./img/demo_3.png" alt="screens" width="738">
</p>




### 📚 A Quick Look at the Migration Styles

  | Method | Best For | What It Does |Pro Tip|
| ------------- | ------------- |------------- |------------- |
| In-Memory| Little/Test Data|Sucks all the data into a Pandas DataFrame first, then pushes it straight to Snowflake.|Super fast for small stuff, but it'll eat your RAM for breakfast if the data is huge!|
|CSV Staging|Medium-Sized Data |Splits the data into chunks, saves them as CSV files locally, uploads those to Snowflake's stage, and finally copies the data into your target table. |Great balance of speed and not overloading your memory. Just know it uses some temporary space on your drive.|
|Parquet Staging|Massive Datasets|Chunks the data and writes it as Parquet files (think tiny, compressed, turbo-charged columns). Then, it stages and loads those.|Our top recommendation! This method is lightning fast because Parquet is so efficient.|

The awesome PyQt window will pop up. From there, you just need to:

Double-Check: Quickly look over the settings it pulled from your .env file.

Log In: If you're using Snowflake SSO, a browser window will open so you can securely log in.

Go Time!: Hit the button and watch the data fly using your chosen migration style.
