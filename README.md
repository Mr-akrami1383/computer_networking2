# Reliable File Transfer Protocol (GBN / Selective Repeat) & Congestion Control

پروژه‌ی درس شبکه‌های کامپیوتری برای انتقال مطمئن فایل روی UDP با پیاده‌سازی پروتکل‌های کنترل خطا (**Go-Back-N** و بخش امتیازی **Selective Repeat**)، شبیه‌سازی شرایط ناپایدار شبکه (از دست رفتن بسته، جابه‌جایی و تأخیر)، کنترل ازدحام (**TCP Reno / Tahoe**) و مصورسازی تغییرات `cwnd` و `ssthresh`.

---

## 📁 ساختار پروژه

```text
computer_networking2/
├── sender.py             # فرستنده اصلی و رابط خط فرمان (CLI) برای GBN، SR و دستور plot
├── receiver.py           # گیرنده فایل و ذخیره در پوشه received_files/
├── sr_sender.py          # منطق پیاده‌سازی فرستنده Selective Repeat (SR)
├── protocol.py           # ساختار بسته‌ها، هدرها و توابع بسته‌بندی/بازگشایی
├── channel.py            # شبیه‌ساز کانال ناپایدار (Loss, Reordering, Delay)
├── visualization.py      # ماژول رسم نمودارهای کنترل ازدحام با matplotlib
├── main.py               # فایل ورودی/کمکی پروژه
├── sample.bin            # فایل تست کوچک (۵۰ بایت) برای اجرای تست‌های استاندارد
├── large.bin             # فایل تست بزرگ (۱۰۰ کیلوبایت) برای مشاهده رفتار کامل کنترل ازدحام
├── received_files/       # پوشه ذخیره فایل‌های دریافت‌شده (recv_sample.bin, recv_large.bin)
├── cwnd_plot.png         # خروجی نمودار تغییرات cwnd و ssthresh (دستور plot)
├── tahoe_vs_reno.png     # نمودار مقایسه رفتار TCP Tahoe و TCP Reno
└── test_results          # گزارش نتایج تست‌های سرتاسری (E2E)
```

---

## ⚙️ پیش‌نیازها و نصب

* **Python 3.x** (تست‌شده با Python 3.14)
* کتابخانه **matplotlib** برای رسم نمودارها

برای نصب وابستگی در محیط پایتون خود، دستور زیر را در ترمینال (داخل پوشه پروژه) اجرا کنید:

```powershell
python -m pip install matplotlib
```

> **نکته برای کاربران ویندوز در صورت بروز خطای شبکه (`ConnectionResetError` یا `timeout`):**  
> می‌توانید از یک mirror جایگزین استفاده کنید:
> ```powershell
> python -m pip install --index-url https://pypi.tuna.tsinghua.edu.cn/simple --trusted-host pypi.tuna.tsinghua.edu.cn matplotlib
> ```

---

## 🚀 نحوه اجرا

پروژه از دو ترمینال همزمان (یکی برای گیرنده و یکی برای فرستنده) استفاده می‌کند.

### ۱. اجرای گیرنده (ترمینال اول)
```powershell
python receiver.py
```
فایل‌های دریافت‌شده به‌صورت خودکار در پوشه‌ی `received_files/` ذخیره می‌شوند.

### ۲. اجرای فرستنده (ترمینال دوم)
```powershell
python sender.py
```

---

## 💻 دستورات خط فرمان (CLI)

در محیط تعاملی `sender.py` می‌توانید از دستورات زیر استفاده کنید:

### ارسال فایل (`send`)
```text
send <filename> <mode> <loss_rate> <corrupt_rate> <window_size> <reorder_rate>
```
* **`filename`**: نام فایل مبدأ (مثلاً `sample.bin` یا `large.bin`)
* **`mode`**: حالت پروتکل انتقال (`gbn` یا `sr`)
* **`loss_rate`**: نرخ از دست رفتن بسته (مثلاً `0.05` برای ۵٪)
* **`corrupt_rate`**: نرخ خرابی بسته (مثلاً `0`)
* **`window_size`**: اندازه پنجره ارسال (مثلاً `15` یا `20`)
* **`reorder_rate`**: نرخ جابه‌جایی بسته‌ها

**مثال‌های اجرا:**
```text
# تست GBN با فایل استاندارد sample.bin
send sample.bin gbn 0.05 0 15 0

# تست GBN با فایل بزرگتر برای مشاهده واضح‌تر نوسانات cwnd
send large.bin gbn 0.05 0 20 0
```

### رسم نمودار کنترل ازدحام (`plot`)
پس از انجام یک انتقال، با اجرای دستور زیر نمودار تغییرات `cwnd` و `ssthresh` ساخته و در فایل `cwnd_plot.png` ذخیره می‌شود:
```text
plot
```

---

## 🧪 نتایج تست‌ها (T5 تا T8)

جزئیات کامل خروجی تست‌ها در فایل `test_results` ثبت شده است:

| تست | موضوع | فایل تست | وضعیت | توضیحات |
| :--- | :--- | :--- | :---: | :--- |
| **T5** | Loss Handling (GBN) | `sample.bin` | ✅ OK | `Integrity: MATCH` |
| **T6** | Reordering Handling (GBN) | `sample.bin` | ✅ OK | `Integrity: MATCH` |
| **T7** | Fast Retransmit (GBN) | `sample.bin` | ✅ OK | `Integrity: MATCH` |
| **T8** | Congestion Control Plot | `sample.bin` / `large.bin` | ✅ OK | خروجی `cwnd_plot.png` با موفقیت تولید شد |

> **نکته تحلیلی:**  
> فایل `sample.bin` حجم کوچکی (۵۰ بایت / ۱ بسته) دارد؛ بنابراین در تست‌های مبتنی بر آن مقادیر `Retransmissions`، `FastRtx` و `Timeouts` معمولاً صفر باقی می‌مانند و نمودار `cwnd_plot.png` کوتاه است. برای مشاهده‌ی رفتار کامل **Slow Start**، **Fast Retransmit** و کاهش پنجره، انتقال با `large.bin` (۱۰۰ کیلوبایت) در نظر گرفته شده است.

---

## 📊 نمودارها

* **`cwnd_plot.png`**: نمایش لحظه‌ای اندازه پنجره ازدحام (`cwnd`) و آستانه (`ssthresh`) بر حسب شماره رویداد/ACK در طول انتقال.
* **`tahoe_vs_reno.png`**: نمودار مقایسه‌ای رفتار الگوریتم‌های کنترل ازدحام TCP Tahoe و TCP Reno.

---

## 📌 وضعیت بخش Selective Repeat (`sr`)

* سمت **فرستنده (`sender.py` و `sr_sender.py`)** به‌گونه‌ای به‌روزرسانی شده که حالت `sr` در CLI و منطق انتقال فایل پشتیبانی شود.
* هماهنگی نهایی رفتار تایمرهای مجزا و ACKهای تکی سمت گیرنده (`receiver.py`) منوط به تکمیل پیاده‌سازی SR در سمت گیرنده است.