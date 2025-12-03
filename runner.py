import time
import main  

while True:
    print("شروع تحلیل...")
    try:
        # اینجا تابع اصلی تحلیل شما صدا زده می‌شود
        main.korosh
    except Exception as e:
        print("خطا پیش آمد:", e)
    
    print("یک ساعت صبر می‌کنم...")
    time.sleep(3600)  # برنامه 3600 ثانیه (۱ ساعت) می‌خوابد، سپس دوباره شروع می‌کند